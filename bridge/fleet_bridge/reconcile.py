"""Local app inventory and the node's supervisor; every replica runs through the shim.

fleet-node invokes these operations for commands admitted by the Rust scheduler.
Namespace validation, quotas, draining and preemption stay in the control plane.
"""

from __future__ import annotations

import concurrent.futures
import logging
import socket
import threading
import time
from typing import Any, Callable, Mapping

from .ledger import Need
from .model import AppReplicaSpec, AppRuntime, AppSpec, AppsConfig, ReplicaHealth
from .shim import Replica

log = logging.getLogger(__name__)

# The cluster settings a replica's hash covers, as the file names them. `node_binary` and
# `gpu_port_range` are among them because running replicas were hashed with them.
_SHARED_KEYS = ("scheduler", "scheduler_ca_file", "cluster_token_file", "node_binary", "log_dir", "gpu_port_range")


def load_apps(data: Mapping[str, Any], *, validate_launch: bool = True) -> AppsConfig:
    return AppsConfig.parse(data, validate_launch=validate_launch)


def replica_specs(file: AppsConfig) -> dict[str, AppReplicaSpec]:
    """One AppReplicaSpec per replica, in file order. `config` is the replica's mapping as
    the file gives it (shared keys, the entry, its name and index), which the hash
    covers."""
    raw_apps = {a["name"]: a for a in file.raw.get("apps", [])}
    shared = {k: file.raw[k] for k in _SHARED_KEYS if k in file.raw}

    out: dict[str, AppReplicaSpec] = {}
    for app in file.apps:
        if app.disabled:
            continue
        cluster = file.cluster
        for i in range(app.replicas):
            name = f"{app.name}-{i}"
            config = {**shared, **raw_apps[app.name], "name": name, "kind": app.kind.value}
            if app.kind is AppRuntime.APP:
                config["index"] = i
            if app.kind is not AppRuntime.APP:
                # A prover's image carries its own executable: its hash leaves `node_binary` out.
                config.pop("node_binary", None)
            config.update(shim_binary=file.cluster.shim_binary, shim_state_dir=file.cluster.shim_state_dir)
            if app.services:
                config["shim_network"] = file.cluster.shim_network.dump() if file.cluster.shim_network else None
            out[name] = AppReplicaSpec(name=name, index=i, app=app, cluster=cluster, config=config)
    return out


def need(spec: AppReplicaSpec, *, overcommit: bool = False) -> Need:
    """What the ledger holds for a replica's or a pod's run: its `cpus`, its GPUs, and
    its memory: the hard limit, or the request without one (or with `overcommit`). A
    pod's disk is a claim of its own."""
    app = spec.app
    limit = None if overcommit else app.memory_limit_gb
    memory = limit if limit is not None else app.memory_gb or 0
    return Need(cpus=app.cpus, gpus=int(app.gpus) if app.kind.takes_gpus else 0, memory_bytes=round(memory * 2**30))


def check_anchor(app: AppSpec) -> None:
    if app.machine and app.machine != socket.gethostname():
        raise ValueError(f"{app.name} is anchored to machine {app.machine}, not this one")


class Supervisor:
    """Keeps this node's bound replicas and pods running.

    A replica is registered when it starts and unregistered before its cleanup. Each
    registered one is stepped (shim.Replica.step) every `interval` seconds in a small
    pool, one step at a time per replica, and its last health is kept: the report reads
    that and never waits for a probe. Nothing here holds resources or state of its own:
    the ledger and the allocation records do, so a restarted bridge adopts what runs."""

    def __init__(self, *, interval: float = 5, workers: int = 16) -> None:
        self.interval = interval
        self.replicas: dict[str, Replica] = {}
        self.healths: dict[str, ReplicaHealth] = {}
        self.busy: set[str] = set()
        self.changed = threading.Condition()
        self.pool = concurrent.futures.ThreadPoolExecutor(workers, thread_name_prefix="replica")

    def start(self, replica: Replica, *, wait: float) -> ReplicaHealth:
        """Registers `replica` and steps it in the caller's thread until it has started
        (Replica.started), or has been refused for good; raises when `wait` seconds pass first, counted again
        from its launch (an image pull can take longer than the app needs to start). It
        stays registered either way: the supervisor keeps trying."""
        name = replica.spec.name
        self._register(replica, busy=True)
        deadline, launched = time.monotonic() + wait, replica.launched
        try:
            while True:
                health = self._record(name, replica, replica.step())
                if replica.started(health) or health.fatal is not None:
                    return health
                if replica.launched and not launched:
                    deadline, launched = time.monotonic() + wait, True
                if time.monotonic() >= deadline:
                    reason = f": {health.error}" if health.error else ""
                    raise RuntimeError(f"{name} did not become healthy{reason}; allocation retained for confirmed cleanup")
                time.sleep(2 if health.error else 0.5)
        finally:
            self._idle(name)

    def watch(self, replica: Replica) -> None:
        """Registers `replica` for the next tick, which launches it unless its execution
        runs already (a bridge restarted under it)."""
        self._register(replica, busy=False)

    def stop(self, name: str, cleanup: Callable[[], None] | None = None) -> None:
        """Unregisters the replica, waits out a step in flight, closes it, then runs
        `cleanup` (what removes its allocation): nothing resumes it meanwhile."""
        with self.changed:
            replica = self.replicas.pop(name, None)
            self.healths.pop(name, None)
            self.changed.wait_for(lambda: name not in self.busy)
        if replica is not None:
            replica.close()
        if cleanup is not None:
            cleanup()

    def names(self) -> set[str]:
        with self.changed:
            return set(self.replicas)

    def health(self, name: str) -> ReplicaHealth | None:
        with self.changed:
            return self.healths.get(name)

    def running(self, name: str) -> Replica | None:
        with self.changed:
            return self.replicas.get(name)

    def tick(self) -> None:
        with self.changed:
            due = [(n, r) for n, r in self.replicas.items() if n not in self.busy]
            self.busy.update(n for n, _ in due)
        for name, replica in due:
            self.pool.submit(self._step, name, replica)

    def settle(self, wait: float) -> None:
        """Steps every replica once now, and waits for that up to `wait` seconds."""
        self.tick()
        with self.changed:
            self.changed.wait_for(lambda: not self.busy, wait)

    def run(self, stop: threading.Event) -> None:
        while not stop.wait(self.interval):
            try:
                self.tick()
            except Exception:
                log.exception("supervisor tick failed")

    def _register(self, replica: Replica, *, busy: bool) -> None:
        name = replica.spec.name
        with self.changed:
            if name in self.replicas:
                raise ValueError(f"{name} is already supervised")
            self.replicas[name] = replica
            if busy:
                self.busy.add(name)

    def _step(self, name: str, replica: Replica) -> None:
        try:
            self._record(name, replica, replica.step())
        except Exception:
            log.exception("stepping %s failed", name)
        finally:
            self._idle(name)

    def _record(self, name: str, replica: Replica, health: ReplicaHealth) -> ReplicaHealth:
        with self.changed:
            # A replica stopped meanwhile has no health any more.
            if self.replicas.get(name) is replica:
                self.healths[name] = health
        return health

    def _idle(self, name: str) -> None:
        with self.changed:
            self.busy.discard(name)
            self.changed.notify_all()
