"""Pods of apps with pods on this node: their records, the revisions they run, and
what each start launches.

A pod is keyed by its app's entry and its key. Its record holds what the scheduler
last set (revision, environment, shape, desired state; labels are the scheduler's) and what the node saw
(generation, state, error, last exit). Each start is a new generation of an allocation in
the node's RuntimeBook under the pod's replica name, `<app>@<key>`, whose execution's
allocation id is the key; a stop cleans that generation up. Its disk outlives its
generations: the ledger holds the disk from the pod's first start to its deletion,
and its run's CPUs and memory while it runs.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

from .ledger import disk_image_bytes
from .model import AppReplicaSpec, AppSpec, ControlPlaneConfig, PodShape, ModelError, Record

KEY = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
ENTRY = re.compile(r"[A-Za-z0-9_.-]{1,63}")
# Report rows: those changed this recently; every row in one report of this many.
CHANGED_WINDOW_S = 60
FULL_LISTING_EVERY = 10
# The entry keys a revision leaves out: they place or schedule the app, not what a pod runs.
UNREVISED = ("disabled", "priority", "replicas", "machine")


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def revision_of(template: dict[str, Any]) -> str:
    """A template's revision: the SHA-256 of its canonical JSON."""
    return hashlib.sha256(canonical(template)).hexdigest()


def template_of(entry: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in entry.items() if k not in UNREVISED}



# What a pod's report row carries of its last exit; the shim's status has more (`started_at`).
EXIT_FIELDS = ("code", "oom_killed", "finished_at")

@dataclass(kw_only=True)
class Pod(Record):
    app: str
    key: str
    revision: str
    shape: PodShape
    env: dict[str, str] = field(default_factory=dict)
    # running or stopped: what the scheduler last asked for.
    desired: str = "stopped"
    # What the node saw last: its state, why it failed, how its container last exited.
    state: str = "stopped"
    generation: int = 0
    error: str | None = None
    exit: dict[str, Any] | None = None
    # The names of the variables its current generation got once.
    env_once_keys: list[str] = field(default_factory=list)
    updated_at: float = 0
    # Since when it has answered its health check idle while running, if it does.
    idle_since: float | None = None

    def __post_init__(self) -> None:
        if not ENTRY.fullmatch(self.app) or not KEY.fullmatch(self.key) or not re.fullmatch(r"[0-9a-f]{64}", self.revision):
            raise ModelError("a pod has an app entry name, a key ([a-z0-9][a-z0-9-]{0,62}) and a revision")
        if self.desired not in ("running", "stopped"):
            raise ModelError("a pod's desired state is running or stopped")

    @property
    def name(self) -> str:
        """Its replica name: the RuntimeBook record, the node log and the ledger's holders."""
        return f"{self.app}@{self.key}"

    @property
    def run_holder(self) -> str:
        return f"pod:{self.name}"

    @property
    def disk_holder(self) -> str:
        return f"disk:{self.name}"

    def row(self) -> dict[str, Any]:
        """Its report row."""
        return {"app": self.app, "key": self.key, "state": self.state, "revision": self.revision,
                "generation": self.generation, **({"error": self.error} if self.error else {}),
                **({"exit": {k: v for k, v in self.exit.items() if k in EXIT_FIELDS}} if self.exit else {}),
                "env_once_keys": self.env_once_keys,
                **({"idle_since": self.idle_since} if self.idle_since is not None else {}),
                "updated_at": self.updated_at}

    def observe(self, state: str, *, error: str | None = None, exit: dict[str, Any] | None = None,
                idle: bool = False) -> bool:
        """Records what the node sees; whether it changed. A running pod that answers idle
        keeps the time it first did."""
        exit = exit if exit is not None else self.exit
        idle_since = (self.idle_since or time.time()) if idle and state == "running" else None
        if (state, error, exit, idle_since) == (self.state, self.error, self.exit, self.idle_since):
            return False
        self.state, self.error, self.exit, self.idle_since, self.updated_at = state, error, exit, idle_since, time.time()
        return True


def launch_spec(pod: Pod, template: dict[str, Any], cluster: ControlPlaneConfig,
                env_once: dict[str, str] | None = None) -> AppReplicaSpec:
    """What a start of `pod` runs: its template (the app's, with the pod's own launch
    over it, as the scheduler sends it) with the pod's own environment and shape, and its disk."""
    shape = pod.shape
    limits = {"cpus": shape.cpus, "cpu_limit": shape.cpu_limit, "memory_gb": shape.memory_gb,
              "memory_limit_gb": shape.memory_limit_gb}
    if template.get("extensions") or template.get("access_policy_sha256") is not None:
        # A policy-bound pod: the scheduler launches it with its shape's limits, and its node
        # reserves what the scheduler counts, its CPUs and its memory limit.
        limits = {"cpus": shape.cpus, "memory_gb": shape.memory_limit_gb}
    entry = {**template, "name": pod.app, "replicas": 0, "gpus": 0,
             "env": {**template.get("env", {}), **pod.env, **(env_once or {})}, **limits}
    app = AppSpec.load(entry)
    if app.pods is None:
        raise ValueError(f"{pod.app}: its revision {pod.revision[:12]} is not an app with pods")
    if not app.image or app.user is None:
        raise ValueError(f"{pod.name}: a pod runs an image as a numeric user; its template gives neither its own")
    # The binding hash covers what makes a generation: an allocation that differs is cleaned first.
    config = {"pod": pod.key, "revision": pod.revision, "env": pod.env, "shape": shape.dump(),
              "env_once": sorted(env_once or {}), "shim_binary": cluster.shim_binary, "shim_state_dir": cluster.shim_state_dir}
    return AppReplicaSpec(name=pod.name, index=0, app=app, cluster=cluster, config=config,
                          pod=pod.key, disk_bytes=disk_image_bytes(shape.disk_gb, shape.inode_ratio))


class Pods:
    """The pod records and revisions under `root`."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.revisions = root / ".revisions"
        self.revisions.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = threading.Lock()
        # Deleted pods, by name, with when: report rows for the changed window.
        self.deleted: dict[str, Pod] = {}

    def _path(self, app: str, key: str) -> Path:
        if not ENTRY.fullmatch(app) or not KEY.fullmatch(key):
            raise ValueError(f"invalid pod {app}/{key}")
        return self.root / app / f"{key}.json"

    def read(self, app: str, key: str) -> Pod | None:
        try:
            return Pod.read(str(self._path(app, key)))
        except FileNotFoundError:
            return None

    def write(self, pod: Pod) -> None:
        path = self._path(pod.app, pod.key)
        path.parent.mkdir(exist_ok=True, mode=0o700)
        _atomic(path, pod.dump())

    def delete(self, pod: Pod) -> None:
        self._path(pod.app, pod.key).unlink(missing_ok=True)
        pod.observe("deleted")
        with self.lock:
            self.deleted[pod.name] = pod

    def all(self, app: str | None = None) -> Iterator[Pod]:
        for directory in sorted(self.root.iterdir()) if self.root.is_dir() else []:
            if directory.name.startswith(".") or not directory.is_dir() or app is not None and directory.name != app:
                continue
            for path in sorted(directory.glob("*.json")):
                try:
                    yield Pod.read(str(path))
                except FileNotFoundError:
                    continue

    def put_revision(self, revision: str, template: dict[str, Any]) -> None:
        """Keeps `template` as `revision`, which must be its hash."""
        if revision_of(template) != revision:
            raise ValueError("the revision does not match its template")
        path = self.revisions / f"{revision}.json"
        if not path.exists():
            _atomic(path, template)

    def template(self, revision: str) -> dict[str, Any]:
        if not re.fullmatch(r"[0-9a-f]{64}", revision):
            raise ValueError("invalid revision")
        with open(self.revisions / f"{revision}.json") as file:
            template: dict[str, Any] = json.load(file)
        return template

    def drop_unpinned(self) -> None:
        """Deletes the revisions no pod pins."""
        pinned = {m.revision for m in self.all()}
        for path in self.revisions.glob("*.json"):
            if path.stem not in pinned:
                path.unlink(missing_ok=True)

    def rows(self, pods: list[Pod], *, full: bool, now: float) -> list[dict[str, Any]]:
        """The report's rows: every pod's with `full`, else those changed in the window;
        and deleted pods' in the window after their deletion."""
        with self.lock:
            self.deleted = {n: m for n, m in self.deleted.items() if now - m.updated_at < CHANGED_WINDOW_S}
            deleted = list(self.deleted.values())
        return [m.row() for m in pods if full or now - m.updated_at < CHANGED_WINDOW_S] + [m.row() for m in deleted]

    def remove_app(self, app: str) -> None:
        """Forgets an app's pod records, once its pods are deleted."""
        shutil.rmtree(self._path(app, "x").parent, ignore_errors=True)


def _atomic(path: Path, value: Any) -> None:
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, suffix=".tmp") as file:
        json.dump(value, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(file.name, path)


def changed(pod: Pod, revision: str, env: dict[str, str], shape: PodShape, env_once: dict[str, str]) -> bool:
    """Whether a start asks for another generation than the pod's current one."""
    return bool(env_once) or (pod.revision, pod.env, pod.shape) != (revision, env, shape)

