"""Local stdio adapter to trusted-shim, which runs every app replica and batch job.
No scheduling, proof or Docker implementation.

Persisted allocations choose their cleanup executable independently of the
current apps.yaml.
"""
from __future__ import annotations

import base64
import calendar
import hashlib
import http.client
import json
import logging
import os
import re
import socket
import stat
import struct
import subprocess
import tempfile
import threading
import time
import urllib.request
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from .model import (POD_ISOLATION, AppReplicaSpec, AppRuntime, ControlPlaneConfig, ExecutorKind, PodShape, Record,
                    ReplicaHealth, RuntimeIdentity, ServiceProtocol, to_dict)

CAPABILITY = "shim-docker-v1"

# How a launch request is formed. Revision 3 adds a rotated container log
# (LOG_LIMIT) to every Docker launch, on a node whose shim isolates. Revision 2
# runs a Docker container with `cpus` and `memory_gb` as ledger reservations,
# not container limits, and gives a GPU app every NVIDIA driver capability.
# Revision 1 sets them as hard limits and adds nothing to the environment. The
# shim replays a launch only when the request is identical, so an allocation
# keeps the revision it was launched with, and its record keeps the request.
LAUNCH_REVISION = 3
# Docker's log of a revision 3 container: 16 MiB per file, three files.
LOG_LIMIT = {"bytes": 16 * 2**20, "files": 3}
# A node whose shim isolates containers: capabilities, privileges, processes,
# a read-only root, rotated logs and the isolated network.
ISOLATION_CAPABILITY = "shim-isolation-v1"
# A node that runs policy-bound pods too: its shim mounts their disks for the native driver.
POD_NATIVE_DISKS_CAPABILITY = "shim-openshell-disks-v1"
# A node whose shim hands a pod's disk from its unbound launch over to its policy-bound one.
POD_DISK_ADOPTION_CAPABILITY = "shim-openshell-disk-adoption-v1"
# A node that runs pods: an isolating shim with image-file disks, and a disk budget.
PODS_CAPABILITY = "shim-pods-v1"
# The node reports how long a pod has answered its health check idle (`idle_since`).
POD_IDLE_CAPABILITY = "shim-pods-idle-v1"
# The CPU weight of a container that reserves no CPU (`cpus: 0`), Docker's
# `--cpu-shares`; the default weight is 1024. Under contention such a replica
# yields to reserved ones, and its `cpu_limit` caps it either way.
UNRESERVED_CPU_SHARES = 64
# A node whose bridge sets an entry's cpu_limit and memory_limit_gb as hard limits.
LIMITS_CAPABILITY = "shim-limits-v1"
# A node whose shim gives a container a CPU weight.
CPU_SHARES_CAPABILITY = "shim-cpu-shares-v1"
# A TEE node whose operator lets tenants that reserve no CPU share its VM.
TEE_CPU_OVERCOMMIT_CAPABILITY = "shim-tee-cpu-overcommit-v1"
# A node whose shim runs a container on the host's network.
HOST_NETWORK_CAPABILITY = "shim-host-network-v1"
# A node whose shim runs a batch job: a container without a network that ends with its
# process, reports how it ended, keeps its output, and gets a batch's grace to stop.
BATCH_CAPABILITY = "shim-batch-v1"
BATCH_FEATURES = ("runtime-run-to-completion-v1", "runtime-exit-status-v1", "runtime-logs-v1",
                  "runtime-network-v1", "runtime-long-stop-v1")


# A shim that keeps a tunnel to each of several relays (`shim_network.relays`).
RELAYS_FEATURE = "relay-members-v1"


def binding_hash(spec: AppReplicaSpec) -> str:
    """The full digest of the replica's own mapping from the apps file, which persisted
    allocations compare against: a bridge upgrade never replaces a running app by
    itself. Priority is scheduling metadata, and the node's shim, tunnel program and
    relays serve a generation without being part of it: none of them restarts a container."""
    config = {k: v for k, v in spec.config.items() if k not in ("priority", "shim_binary")}
    if isinstance(network := config.get("shim_network"), dict):
        config["shim_network"] = {k: v for k, v in network.items() if k not in ("tunnel_binary", "relays")}
    return hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()


def same_generation(record: "Allocation", spec: AppReplicaSpec) -> bool:
    """Whether `record`'s allocation is the generation `spec` describes. A newer shim over
    the same state directory, in the same mode, takes over its predecessor's executions."""
    return (record.replica is not None and record.spec == binding_hash(spec)
            and record.state_dir == spec.cluster.shim_state_dir and record.daemon == spec.cluster.shim_daemon)


def outdated(record: "Allocation", spec: AppReplicaSpec) -> bool:
    """Whether `record`'s allocation, of the generation `spec` describes, is still served by
    the shim program or the network settings the node had before."""
    bound = record.bound()
    return bound is not None and same_generation(record, spec) and (
        record.binary != spec.cluster.shim_binary or bound.cluster.shim_network != spec.cluster.shim_network)


def spec_hash(spec: AppReplicaSpec) -> str:
    return binding_hash(spec)[:16]


def _http_ok(url: str) -> bool:
    return _http_probe(url)[0]


# A health answer with this header set to `true` says the app is idle: it may be stopped.
IDLE_HEADER = "Fleet-Idle"


def _http_probe(url: str) -> tuple[bool, bool]:
    """Whether the app answers 200, and whether that answer says it is idle."""
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            ok = r.status == 200
            return ok, ok and (r.headers.get(IDLE_HEADER) or "").strip().lower() == "true"
    except Exception:
        return False, False


def required_capability(spec: AppReplicaSpec) -> str:
    if spec.kind is not AppRuntime.APP:
        return "shim-prover-v1"
    if spec.app.native_access:
        if spec.app.service_protocol is ServiceProtocol.TCP:
            return "shim-openshell-tcp-services-v1"
        return "shim-openshell-services-v1" if spec.app.services else "shim-openshell-provisioning-v1"
    if spec.app.runtime.driver in ("tee", "tee-simulation"):
        return "shim-" + spec.app.runtime.driver + "-v1"
    if spec.app.service_protocol is ServiceProtocol.TCP:
        return "shim-tcp-v1"
    if any(rule.single_use for rule in spec.app.ingress.values()):
        return "shim-single-use-ingress-v1"
    if spec.app.ingress or "control" in spec.app.services:
        return "shim-management-v1"
    if spec.app.port_base == 0:
        return "shim-automatic-port-v1"
    if spec.app.services:
        return "shim-network-v1"
    if spec.app.container_port is not None or spec.app.entrypoint is not None:
        return "shim-runtime-v2"
    return CAPABILITY


def required_capabilities(spec: AppReplicaSpec) -> set[str]:
    """Requirements compose; automatic ports never replace network support."""
    app = spec.app
    required = {required_capability(spec)}
    if app.native_access and (app.gpus or app.mounts):
        required.add("shim-openshell-attachments-v1")
    if app.native_access and app.pods:
        required.add(POD_NATIVE_DISKS_CAPABILITY)
    if app.native_access and (app.ingress or "control" in app.services):
        required.add("shim-openshell-ingress-v1")
    if app.native_access and any(r.forward_headers for r in app.ingress.values()):
        required.add("shim-openshell-forward-headers-v1")
    if app.runtime.driver == "docker":
        required.add(CAPABILITY)
    required.update("runtime-extension:" + key for key in app.extensions)
    if app.access_policy_sha256 is not None:
        required.add("shim-openshell-access-v1")
        if app.runtime.driver in ("tee", "tee-simulation"):
            required.add("shim-" + app.runtime.driver + "-v1")
        return required
    if app.runtime.driver in ("docker", "tee", "tee-simulation"):
        required.update(name for name, needed in (
            ("shim-network-v1", bool(app.services)),
            ("shim-runtime-v2", app.container_port is not None or app.entrypoint is not None),
            ("shim-automatic-port-v1", app.port_base == 0),
            ("shim-private-env-v1", any(r.bearer_env for r in app.ingress.values())),
            ("shim-forward-headers-v1", any(r.forward_headers for r in app.ingress.values())),
            ("shim-tcp-v1", app.runtime.driver != "docker" and app.service_protocol is ServiceProtocol.TCP),
            ("shim-management-v1", app.runtime.driver != "docker" and (bool(app.ingress) or "control" in app.services)),
            ("shim-single-use-ingress-v1", app.runtime.driver != "docker" and any(r.single_use for r in app.ingress.values())),
            (LIMITS_CAPABILITY, app.cpu_limit is not None or app.memory_limit_gb is not None),
            (CPU_SHARES_CAPABILITY, app.cpus == 0),
            (HOST_NETWORK_CAPABILITY, app.network is not None),
            (TEE_CPU_OVERCOMMIT_CAPABILITY, app.cpus == 0 and app.runtime.driver in TEE_DRIVERS),
            # A pod is isolated on the isolated network whether or not its entry says so.
            (ISOLATION_CAPABILITY, app.isolation is not None or app.network == "isolated" or app.pods is not None),
            (PODS_CAPABILITY, app.pods is not None),
        ) if needed)
    return required


def _helper_problem(path: str) -> str | None:
    """Why shim would refuse this helper, or None for a regular executable nobody else can modify."""
    try:
        mode = os.stat(path).st_mode
    except OSError as error:
        return error.strerror or "cannot be read"
    if not stat.S_ISREG(mode):
        return "not a regular file"
    if mode & 0o022:
        return "group or others can write it"
    if not mode & 0o111:
        return "not executable"
    return None


def capabilities(config: ControlPlaneConfig) -> list[str]:
    if not all(isinstance(p, str) and os.path.isabs(p) and "\x00" not in p
               for p in (config.shim_binary, config.shim_state_dir)):
        return []
    try:
        if config.shim_daemon:
            value = daemon_call(config.shim_state_dir, socket.gethostname(), {"operation": "capabilities"}, timeout=5)
        else:
            result = subprocess.run([config.shim_binary, "--capabilities"], capture_output=True, timeout=5, check=True)
            value = json.loads(result.stdout)
        if (not isinstance(value, dict) or type(value.get("protocol")) is not int or value["protocol"] != 1
                or any(not isinstance(value.get(k, []), list) or not all(isinstance(v, str) for v in value.get(k, []))
                       for k in ("drivers", "features"))):
            return []
        if config.shim_daemon:
            check_machine(config, value)
        features = value.get("features", [])
        # A configured tunnel helper gates only the network capabilities; runtimes
        # without services never use it.
        upstream = not config.shim_network or config.shim_network.tunnel_binary is None or (
            "chisel-network-v1" in features and _helper_problem(config.shim_network.tunnel_binary) is None)
        upstream = upstream and (not config.shim_network or not config.shim_network.relays or RELAYS_FEATURE in features)
        modern = "data-plane-v1" in features
        management = "runtime-management-v1" in features
        network = bool(config.shim_network) and modern and upstream
        managed_network = network and management
        native = []
        # Only a node with OpenShell configured can launch a policy-bound app.
        if config.shim_daemon and config.shim_openshell is not None:
            check_openshell(config, value)
            if "openshell-access-v1" in features:
                native.append("shim-openshell-access-v1")
            if "openshell-allocation-v1" in features:
                native.append("shim-openshell-provisioning-v1")
                if "openshell-attachments-v1" in features:
                    native.append("shim-openshell-attachments-v1")
                # A policy-bound pod's disk, which the shim's helper mounts and the native driver binds.
                if "openshell-disks-v1" in features and config.disk_budget_gb > 0:
                    native.append(POD_NATIVE_DISKS_CAPABILITY)
                    if "openshell-disk-adoption-v1" in features:
                        native.append(POD_DISK_ADOPTION_CAPABILITY)
                if config.shim_network and upstream and "openshell-service-health-v1" in features:
                    native.append("shim-openshell-services-v1")
                    if "openshell-tcp-services-v1" in features:
                        native.append("shim-openshell-tcp-services-v1")
                    if "openshell-ingress-v1" in features:
                        native.append("shim-openshell-ingress-v1")
                        if "forward-headers-v1" in features:
                            native.append("shim-openshell-forward-headers-v1")
        local = "docker" in value.get("drivers", [])
        isolating = config.shim_daemon and "docker" in value.get("drivers", []) and "runtime-isolation-v1" in features
        if config.shim_tee and config.shim_tee.driver in value.get("drivers", []) and "tee-startup-v1" in features:
            native.append("shim-" + config.shim_tee.driver + "-v1")
            if config.shim_tee.allow_cpu_overcommit:
                native.append(TEE_CPU_OVERCOMMIT_CAPABILITY)
            local = True
        return native + sorted(f for f in features if isinstance(f, str) and f.startswith("runtime-extension:")) + [name for name, supported in (
            ("shim-chisel-network-v1", network and config.shim_network.tunnel_binary is not None),
            ("shim-cleanup-v1", True),
            ("shim-resume-v1", config.shim_daemon and "runtime-resume-v1" in features and "docker" in value.get("drivers", [])),
            # A TEE restart is admitted afresh: new evidence and a proof each time.
            ("shim-resume-tee-v1", config.shim_daemon and "runtime-resume-tee-v1" in features and config.shim_tee is not None
                and config.shim_tee.driver in value.get("drivers", [])),
            ("shim-private-env-v1", managed_network),
            ("shim-prover-v1", modern and management and "docker" in value.get("drivers", [])),
            ("shim-tcp-v1", managed_network),
            ("shim-single-use-ingress-v1", managed_network and "single-use-ingress-v1" in features),
            ("shim-forward-headers-v1", managed_network and "forward-headers-v1" in features),
            (CAPABILITY, "docker" in value.get("drivers", [])),
            ("shim-automatic-port-v1", modern and management),
            ("shim-runtime-v2", modern),
            ("shim-network-v1", network),
            ("shim-management-v1", managed_network),
            (LIMITS_CAPABILITY, True),
            (CPU_SHARES_CAPABILITY, "runtime-cpu-shares-v1" in features),
            (HOST_NETWORK_CAPABILITY, "docker" in value.get("drivers", []) and "runtime-network-v1" in features),
            (BATCH_CAPABILITY, "docker" in value.get("drivers", []) and all(f in features for f in BATCH_FEATURES)),
            (ISOLATION_CAPABILITY, isolating),
            (PODS_CAPABILITY, isolating and "runtime-disks-v1" in features
             and "runtime-disk-inode-ratio-v1" in features and config.disk_budget_gb > 0),
            (POD_IDLE_CAPABILITY, isolating and "runtime-disks-v1" in features
             and "runtime-disk-inode-ratio-v1" in features and config.disk_budget_gb > 0),
        ) if supported and local]
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return []


class ShimPending(RuntimeError):
    """The daemon took the operation but did not answer within the caller's
    timeout. It runs daemon operations to completion, so this one continues."""


# Volume templates that may expand to nothing without being an error.
OPTIONAL_VOLUME_TEMPLATES = ("scheduler_ca_file",)


# The shim refuses an operation on an execution it does not own with this reason; a refused
# launch leaves such an allocation, with nothing of it to clean.
OWNERSHIP_REFUSAL = "execution is not owned by this allocation"


class ShimRejected(RuntimeError):
    """The shim refused the operation and said why (e.g. an invalid mount or an
    unknown field). The shim's own, bounded reason is carried to the caller so a
    refusal is not lost; the full value is also logged at the node."""

    def __init__(self, reason: Any) -> None:
        text = reason if isinstance(reason, str) else json.dumps(reason, sort_keys=True)
        logging.getLogger(__name__).warning("shim refused the operation: %s", text[:2000])
        super().__init__(f"shim refused the operation: {text[:200]}")


def daemon_call(state_dir: str, node_id: str, command: dict[str, Any], timeout: float = 150) -> dict[str, Any]:
    """No TCP listener or credentials in argv. Never fall back to direct Docker."""
    path = Path(state_dir) / "control.sock"
    sent = False
    try:
        info = path.lstat()
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("untrusted shim socket")
        payload = json.dumps({"protocol": 1, "node_id": node_id, "command": to_dict(command)}).encode()
        if len(payload) > 1024 * 1024:
            raise ValueError("oversize request")
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(timeout)
            connection.connect(str(path))
            _, uid, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            if uid != os.geteuid():
                raise ValueError("untrusted shim peer")
            connection.sendall(payload)
            connection.shutdown(socket.SHUT_WR)
            sent = True
            data = bytearray()
            while chunk := connection.recv(65536):
                data.extend(chunk)
                if len(data) > 1024 * 1024:
                    raise ValueError("oversize response")
        response = json.loads(data)
        if not isinstance(response, dict) or response.get("protocol") != 1:
            raise ValueError("shim rejected operation")
        if response.get("error") is not None:
            # The shim refused and gave a reason; carry it, don't flatten it to "unavailable".
            raise ShimRejected(response["error"])
        if not isinstance(response.get("result"), dict):
            raise ValueError("shim rejected operation")
        return response["result"]
    except TimeoutError:
        if sent:
            raise ShimPending("shim daemon did not answer in time; the operation continues there") from None
        raise RuntimeError("shim daemon unavailable or rejected operation") from None
    except (OSError, ValueError, TypeError):
        raise RuntimeError("shim daemon unavailable or rejected operation") from None


# A health probe's connector recovery must finish within the probe's own budget.
RECOVERY_TIMEOUT_S = 3
# Resuming a crashed container also runs inside a health probe (30 s budget).
# An unanswered resume keeps going in the daemon; the next probe observes it.
RESUME_TIMEOUT_S = 20
# Consecutive resumes back off from the first to the last delay, in seconds.
# A runtime that stays healthy this long after a resume counts as recovered.
RESUME_BACKOFF_S = (5, 300)
# Each TEE resume costs an attestation admission, with its own proof, of up to
# 300 s; the daemon continues an admission whose caller stopped waiting.
TEE_RESUME_BACKOFF_S = (300, 3600)
RESUME_STABLE_S = 60
TEE_DRIVERS = ("tee", "tee-simulation")


def invoke(binary: str, state_dir: str, node_id: str, command: dict[str, Any], *, daemon: bool = False,
           timeout: float | None = None) -> dict[str, Any]:
    if daemon:
        if timeout is None:
            # A TEE launch or resume waits for its attestation admission (300 s).
            driver = (command.get("request", {}) if command.get("operation") == "launch" else command).get("driver")
            timeout = 330 if command.get("operation") in ("launch", "resume") and driver in TEE_DRIVERS else 150
        return daemon_call(state_dir, node_id, command, timeout=timeout)
    # Environment/credentials travel over private stdin, never shell text or argv.
    try:
        result = subprocess.run([binary, "--state-dir", state_dir, "--node-id", node_id],
            input=json.dumps(to_dict(command)), capture_output=True, text=True, timeout=max(150, timeout or 0), check=True)
        return json.loads(result.stdout)
    except subprocess.CalledProcessError as error:
        # The process's output is untrusted and may echo mount sources or environment; keep it in
        # the node log, send only a generic failure upward (it reaches the tenant-readable report).
        detail = ((error.stderr or "") + (error.stdout or "")).strip()
        if detail:
            logging.getLogger(__name__).warning("shim exited %s: %s", error.returncode, detail[-2000:])
        raise RuntimeError("shim operation failed") from None
    except (OSError, ValueError, subprocess.SubprocessError):
        raise RuntimeError("shim operation failed") from None


@dataclass(kw_only=True)
class Allocation(Record):
    executor: ExecutorKind
    execution: RuntimeIdentity
    spec: str
    binary: str
    state_dir: str
    driver: str = "docker"
    access_policy_sha256: str | None = None
    daemon: bool = False
    cleaned: bool = False
    # A record without one holds a revision 1 launch.
    launch_revision: int = 1
    # The grace the app was launched with; its removal waits for it.
    stop_timeout_s: int = 30
    # The replica as bound (its spec, with execution, revision and GPU ids) and the launch
    # request sent for it: what a restarted node adopts and replays, whatever apps.yaml
    # says by then. A native-access app's has no request.
    replica: dict[str, Any] | None = None
    request: dict[str, Any] | None = None

    def bound(self) -> AppReplicaSpec | None:
        return AppReplicaSpec.load(self.replica) if self.replica is not None else None


class RuntimeBook:
    def __init__(self, root: Path) -> None:
        self.root = root

    def path(self, name: str) -> Path:
        return self.root / (hashlib.sha256(name.encode()).hexdigest() + ".json")

    def read(self, name: str) -> Allocation | None:
        try:
            return Allocation.read(str(self.path(name)))
        except FileNotFoundError:
            return None

    def write(self, name: str, record: Allocation) -> None:
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tempfile.NamedTemporaryFile(mode="w", dir=self.root, delete=False) as f:
            tmp = f.name
            try:
                json.dump(record.dump(), f)
                f.flush()
                os.fsync(f.fileno())
                os.replace(tmp, self.path(name))
                fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            finally:
                if os.path.exists(tmp):
                    os.unlink(tmp)

    def bind(self, spec: AppReplicaSpec, command_id: str | None, *, revision: int = LAUNCH_REVISION) -> AppReplicaSpec:
        """The replica's allocation: the uncleaned one it has, unchanged, or the next
        generation, launched with request `revision` and the GPU ids `spec` names."""
        previous = self.read(spec.name)
        if not command_id:
            raise ValueError("shim launch requires a durable command id")
        if previous and not previous.cleaned:
            if not same_generation(previous, spec):
                raise ValueError("active shim allocation differs; drain and clean it before changing settings")
            if outdated(previous, spec):
                previous = self.follow(spec.name, previous, spec)
            bound = previous.bound()
            assert bound is not None  # same_generation holds only a bound record
            return bound
        if previous and previous.execution.lease_id == command_id:
            raise ValueError("completed allocation cannot be relaunched by replay")
        if not spec.cluster.shim_binary or not spec.cluster.shim_state_dir:
            raise ValueError("shim is not configured")
        if previous and previous.driver == spec.app.runtime.driver == "docker":
            # Every generation of a Docker allocation runs in the same shim slot, which the
            # shim gives the next one only once the slot's own is deleted. The node's record
            # can say cleaned while the shim still runs it; the shim's delete settles that.
            self.delete(previous.execution, binary=spec.cluster.shim_binary, state_dir=spec.cluster.shim_state_dir,
                        daemon=spec.cluster.shim_daemon, driver="docker", timeout=previous.stop_timeout_s + 120)
        execution = RuntimeIdentity(namespace=spec.app.namespace, workload=spec.app.app,
            allocation_id=spec.allocation_id, lease_id=command_id,
            generation=previous.execution.generation + 1 if previous else 1,
            node_id=socket.gethostname())
        bound = replace(spec, execution=execution, launch_revision=revision)
        self.write(spec.name, Allocation(executor=ExecutorKind.SHIM, execution=execution,
            spec=binding_hash(spec), binary=spec.cluster.shim_binary, state_dir=spec.cluster.shim_state_dir,
            daemon=spec.cluster.shim_daemon, driver=spec.app.runtime.driver, access_policy_sha256=spec.app.access_policy_sha256,
            launch_revision=revision, stop_timeout_s=spec.app.stop_timeout_s, replica=bound.dump(),
            request=None if spec.app.native_access else launch_request(bound)))
        return bound

    def follow(self, name: str, record: Allocation, spec: AppReplicaSpec) -> Allocation:
        """`record`, of the generation `spec` describes, served from now on by `spec`'s shim
        binary: the replica it binds names the node's current programs and relays."""
        bound = record.bound()
        assert bound is not None
        moved = replace(record, binary=spec.cluster.shim_binary,
                        replica=replace(bound, cluster=spec.cluster, config=spec.config).dump())
        self.write(name, moved)
        return moved

    def cleanup(self, name: str) -> None:
        record = self.read(name)
        if not record or record.cleaned:
            return
        if record.driver == "openshell" or record.access_policy_sha256 is not None:
            # Bind-before-actor failures still need a durable cancellation fence.
            invoke(record.binary, record.state_dir, socket.gethostname(),
                {"operation": "allocate", "execution": record.execution, "driver": record.driver}, daemon=record.daemon)
        self.delete(record.execution, binary=record.binary, state_dir=record.state_dir, daemon=record.daemon,
                    driver=record.driver, timeout=record.stop_timeout_s + 120)
        record.cleaned = True
        self.write(name, record)

    @staticmethod
    def delete(execution: RuntimeIdentity, *, binary: str, state_dir: str, daemon: bool, driver: str, timeout: float) -> None:
        """Has the shim delete `execution`, which it confirms; deleting a deleted one does nothing."""
        try:
            result = invoke(binary, state_dir, socket.gethostname(),
                {"operation": "delete", "execution": execution, **({"driver": driver} if driver != "docker" else {})},
                daemon=daemon, timeout=timeout)
        except ShimRejected as refusal:
            # The shim does not own this execution: a launch it refused (an invalid contract)
            # left an allocation it never took, so there is nothing of this execution to clean.
            # A running container always belongs to the execution the shim does own.
            if OWNERSHIP_REFUSAL not in str(refusal):
                raise
            logging.getLogger(__name__).warning("shim holds another execution of allocation %s/%s/%s; "
                "nothing of generation %s to delete", execution.namespace, execution.workload,
                execution.allocation_id, execution.generation)
            return
        if result.get("cleaned") is not True:
            raise RuntimeError("shim cleanup is not confirmed")


def launch_limits(spec: AppReplicaSpec) -> dict[str, int | None]:
    """The container's hard CPU and memory limits; the shim sets none for a null.
    An entry's `cpu_limit` and `memory_limit_gb`, when it sets them, are those
    limits. Otherwise a revision 2 Docker launch has none: the node ledger's claim of
    `cpus` and `memory_gb` alone accounts for them; revision 1 and TEE launches
    set those. A replica that reserves no CPU also gets a low CPU weight; an
    entry without the new settings sends exactly the request it always has."""
    app = spec.app
    if app.runtime.driver == "docker" and spec.launch_revision >= 2:
        limits: dict[str, int | None] = {"cpu_millicores": None, "memory_bytes": None}
    else:
        limits = {"cpu_millicores": round(app.cpus * 1000),
            "memory_bytes": round(app.memory_gb * 2**30) if app.memory_gb is not None else None}
    if app.cpu_limit is not None:
        limits["cpu_millicores"] = round(app.cpu_limit * 1000)
    if app.memory_limit_gb is not None:
        limits["memory_bytes"] = round(app.memory_limit_gb * 2**30)
    if app.cpus == 0 and spec.launch_revision >= 2:
        limits["cpu_shares"] = UNRESERVED_CPU_SHARES
    return limits


def launch_request(spec: AppReplicaSpec) -> dict[str, Any]:
    app, gpus = spec.app, spec.gpus
    if spec.execution is None or app.port_base is None or not app.image:
        raise ValueError("shim needs a persisted execution, image and port_base")
    # On the host's network nothing maps a port: the container listens on its own.
    host = app.network == "host"
    port = app.container_port if host else app.port_base + spec.index if app.port_base else 0
    revision = spec.launch_revision
    # Explicit manifest substitution, shared by all containers. No credential
    # contents or worker-specific environment is injected into workloads.
    # Revision 2 counts at least one CPU.
    fill = {**{k: v for k, v in to_dict(app).items() if isinstance(v, (str, int, float))},
        "port": app.container_port or port, "index": spec.index, "name": spec.name,
        "machine": socket.gethostname(), "gpu_count": len(gpus),
        "cpu_count": max(1, int(app.cpus)) if revision >= 2 else int(app.cpus),
        "gpus": ",".join(str(i) for i in range(len(gpus))),
        "scheduler": spec.cluster.scheduler or "",
        "scheduler_ca_file": spec.cluster.scheduler_ca_file or "",
        "cluster_token_file": spec.cluster.cluster_token_file or ""}
    volumes = []
    for volume in app.volumes:
        path, _, options = volume.format(**fill).partition(":")
        if not path:
            # Only an unset optional template adds no mount: a publicly-trusted scheduler needs
            # no private CA. Any other empty expansion is a misconfiguration; refuse it here
            # rather than start the container without a mount it needs and fail later.
            if any("{%s}" % name in volume.partition(":")[0] for name in OPTIONAL_VOLUME_TEMPLATES):
                continue
            raise ValueError(f"volume {volume!r} expands to an empty source path")
        volumes.append(f"{path}:{path}" + (f":{options}" if options else ""))
    driver = app.runtime.driver
    trust = {"attestation": {"mode": "skip_non_tee"}, "policy_proof": "not_required", "attestation_proof": "not_required"}
    if driver in ("tee", "tee-simulation"):
        tee = spec.cluster.shim_tee
        if not spec.cluster.shim_daemon or not tee or tee.driver != driver:
            raise ValueError("TEE launch requires matching node configuration")
        trust.update(attestation={"mode": "required", "profile": tee.platform}, attestation_proof="required")
    environment = {k: v.format(**fill) for k, v in app.env.items()}
    if driver == "docker" and revision >= 2 and gpus and spec.kind is AppRuntime.APP:
        # The app's own value wins.
        environment.setdefault("NVIDIA_DRIVER_CAPABILITIES", "all")
    isolation = app.isolation or (POD_ISOLATION if app.pods else None)
    revised: dict[str, Any] = {}
    if driver == "docker" and revision >= 3:
        revised["log"] = LOG_LIMIT
    if isolation is not None:
        revised["isolation"] = isolation.to_shim()
    if app.network == "isolated" or app.pods:
        revised["network"] = "isolated"
    if app.pods:
        if spec.disk_bytes is None:
            raise ValueError("a pod launches with its disk")
        target = app.pods.disk_target
        shape = PodShape.load(spec.config["shape"])
        revised["disks"] = [{"name": "home", "target": target, "bytes": spec.disk_bytes,
                             "bytes_per_inode": shape.inode_ratio}]
        # Its home and temporary files are on its disk: a rename from /tmp, a tmpfs, would cross filesystems.
        environment.setdefault("HOME", target)
        environment.setdefault("TMPDIR", target)
    return {"execution": spec.execution, "driver": driver, "image": app.image,
        **({"access_policy_sha256": app.access_policy_sha256} if app.access_policy_sha256 is not None else {}),
        # Carried to the shim with the launch, never into the container (env/labels/files); the shim enforces it.
        **({"extensions": to_dict(app.extensions)} if app.extensions else {}),
        "command": [v.format(**fill) for v in app.command],
        "environment": environment,
        "limits": launch_limits(spec),
        # Application policy admission is separate from the synchronous TEE RA gate.
        "policy": {"issuer": "fleet", "policy_id": "unproved-container-lifecycle", "version": 0, "sha256": ""},
        "trust": trust,
        "services": [{"id": {"namespace": spec.execution.namespace, "workload": spec.execution.workload, "service": name},
            "protocol": "http1" if name == "control" else app.service_protocol.value,
            "endpoint_ref": "control" if name == "control" else f"ingress:{name}" if name in app.ingress else "app"} for name in app.services],
        "driver_options": {"port": port,
            **({"network": "host"} if host else {"container_port": app.container_port} if app.container_port is not None else {}),
            **({"entrypoint": app.entrypoint} if app.entrypoint is not None else {}),
            **({"ingress": {name:{k:v for k,v in to_dict(rule).items() if k not in ("single_use", "forward_headers") or v} for name,rule in app.ingress.items()}} if app.ingress else {}),
            "gpus": gpus, "volumes": volumes,
            "user": app.user, "workdir": app.workdir, "stop_timeout_s": app.stop_timeout_s,
            "shm_bytes": (app.shm_gb if app.shm_gb is not None else 16) * 2**30, **revised}}


# How long a running job's shim may leave its questions unanswered before the attempt counts as lost.
JOB_UNANSWERED_S = 300


class JobRun:
    """A batch job's container, run to completion through the shim's Docker driver.

    Its record, in the job's directory, is written before each launch and names the
    shim and the execution, so stopping, removing or checking the container needs
    nothing else, and a job that never ran here has none. A run's container is
    never started again: every launch is a new generation of the job's allocation,
    made once the one before it is confirmed removed."""

    NAME = "run"

    def __init__(self, job_dir: str) -> None:
        self.book = RuntimeBook(Path(job_dir) / ".shim")
        # Where the run's output copied so far ends, so a restarted bridge copies on from there.
        self.since_path = Path(job_dir) / ".shim" / "logs-since"

    def record(self) -> Allocation | None:
        return self.book.read(self.NAME)

    def call(self, record: Allocation, operation: str, timeout: float | None = None) -> dict[str, Any]:
        return invoke(record.binary, record.state_dir, socket.gethostname(),
            {"operation": operation, "execution": record.execution}, daemon=record.daemon, timeout=timeout)

    def launch(self, cluster: ControlPlaneConfig, namespace: str, workload: str, allocation_id: str, *, image: str,
               command: list[str], environment: dict[str, str], limits: dict[str, int | None],
               options: dict[str, Any]) -> dict[str, Any]:
        """Starts the job's next run and returns its status."""
        if not cluster.shim_binary or not cluster.shim_state_dir:
            raise ValueError("shim is not configured")
        previous = self.record()
        if not self.remove():
            raise RuntimeError("the job's previous container is not confirmed removed")
        generation = previous.execution.generation + 1 if previous else 1
        record = Allocation(executor=ExecutorKind.SHIM, spec=allocation_id, binary=cluster.shim_binary,
            state_dir=cluster.shim_state_dir, daemon=cluster.shim_daemon, launch_revision=LAUNCH_REVISION,
            execution=RuntimeIdentity(namespace=namespace, workload=workload, allocation_id=allocation_id,
                lease_id=f"run-{generation}", generation=generation, node_id=socket.gethostname()))
        self.book.write(self.NAME, record)
        self.since_path.unlink(missing_ok=True)
        return invoke(record.binary, record.state_dir, socket.gethostname(), {"operation": "launch", "request": {
            "execution": record.execution, "driver": "docker", "image": image, "command": command,
            "environment": environment, "limits": limits,
            "policy": {"issuer": "fleet", "policy_id": "unproved-container-lifecycle", "version": 0, "sha256": ""},
            "trust": {"attestation": {"mode": "skip_non_tee"}, "policy_proof": "not_required", "attestation_proof": "not_required"},
            "services": [], "driver_options": {**options, "run_to_completion": True}}}, daemon=record.daemon)

    def wait(self, log: BinaryIO, poll_s: float = 2.0) -> dict[str, Any]:
        """Copies the run's output to `log` until its process ends, and returns how it
        ended: the shim's exit status, or {} for a container that is gone."""
        record = self.record()
        if record is None:
            raise RuntimeError("the job has no shim run")
        since = self.since_path.read_text().strip() if self.since_path.exists() else None
        unanswered = 0.0
        while True:
            try:
                status = self.call(record, "inspect")
                if status.get("state") == "failed":
                    return {}
                # Read after the state: once the process has ended, its output is complete.
                since = self._copy(record, log, since)
                if status.get("state") == "stopped":
                    return status.get("exit") or {}
                unanswered = 0.0
            except RuntimeError:
                unanswered += poll_s
                if unanswered > JOB_UNANSWERED_S:
                    raise
            time.sleep(poll_s)

    def _copy(self, record: Allocation, log: BinaryIO, since: str | None) -> str | None:
        """Appends the output written since `since`; returns where the next read starts."""
        while True:
            window = invoke(record.binary, record.state_dir, socket.gethostname(),
                {"operation": "logs", "execution": record.execution, **({"since": since} if since else {})},
                daemon=record.daemon)
            for line in base64.b64decode(window.get("output") or "").splitlines(keepends=True):
                log.write(line.partition(b" ")[2])  # after the line's timestamp
            log.flush()
            since = window.get("next_since") or since
            if since:
                self.since_path.write_text(since)
            if not window.get("more"):
                return since

    def stop(self, grace_s: int) -> None:
        """SIGTERM, then SIGKILL after the grace the run was launched with."""
        record = self.record()
        if record is not None and not record.cleaned:
            try:
                self.call(record, "stop", timeout=grace_s + 60)
            except RuntimeError:
                pass  # `gone` says whether it stopped

    def remove(self, timeout: float | None = None) -> bool:
        """Removes the run's container, stopping it with its grace first; whether
        the shim confirmed it. A run that never reached the shim is fenced there."""
        record = self.record()
        if record is None or record.cleaned:
            return True
        try:
            if self.call(record, "delete", timeout=timeout).get("cleaned") is not True:
                return False
        except RuntimeError:
            return False
        record.cleaned = True
        self.book.write(self.NAME, record)
        return True

    def gone(self) -> bool:
        """Whether no container of the job runs: none was launched, it was removed,
        or its process has ended. An unanswered question counts as still running."""
        record = self.record()
        if record is None or record.cleaned:
            return True
        try:
            return self.call(record, "inspect").get("state") == "stopped"
        except RuntimeError:
            return False


# The Docker daemon the shim's driver uses; the environment cannot select another.
DOCKER_SOCKET = "/var/run/docker.sock"
DOCKER = ("docker", f"--host=unix://{DOCKER_SOCKET}")
# How long `docker image inspect` may take before the image counts as missing.
IMAGE_CHECK_TIMEOUT_S = 30
# A pull's own budget, separate from the app's ready_timeout_s.
PULL_TIMEOUT_S = 3600
# The shim's Docker driver names each container after its allocation's slot.
CONTAINER_NAME = re.compile(r"trusted-shim-[0-9a-f]{64}")


def _docker_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k not in ("DOCKER_HOST", "DOCKER_CONTEXT")}


def image_present(image: str) -> bool:
    """Whether the shim's Docker holds `image`; an unanswered check counts as no."""
    try:
        return subprocess.run([*DOCKER, "image", "inspect", "--format", "{{.Id}}", "--", image], capture_output=True,
                              env=_docker_env(), timeout=IMAGE_CHECK_TIMEOUT_S).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def pull_image(name: str, image: str, timeout: float = PULL_TIMEOUT_S, *, config: str | None = None) -> None:
    """Fetches `image` into the shim's Docker within `timeout` seconds, with the registry
    logins of Docker's client configuration `config` (the node user's by default)."""
    env = _docker_env() if config is None else {**_docker_env(), "DOCKER_CONFIG": config}
    try:
        result = subprocess.run([*DOCKER, "pull", "--", image], capture_output=True, text=True,
                                env=env, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"{name}: pulling image {image} did not finish within {timeout:g} s") from None
    except OSError as error:
        raise RuntimeError(f"{name}: could not pull image {image}: {error}") from None
    if result.returncode != 0:
        detail = (result.stderr.strip() or result.stdout.strip())[-500:]
        raise RuntimeError(f"{name}: could not pull image {image}: {detail or f'docker pull exited with {result.returncode}'}")


def adopt_disks(record: Allocation, *, user: str | None) -> list[str]:
    """Hands the disk of pod allocation `record`, an unbound launch the node has cleaned up,
    over to the allocation's next generation, its first policy-bound launch, as `user`: the
    shim keys the native driver's disks apart from Docker's. The disk keeps its data and its
    owner, so `user` must be the one it was made for. Adopting again moves nothing."""
    execution = replace(record.execution, generation=record.execution.generation + 1)
    result = invoke(record.binary, record.state_dir, socket.gethostname(),
                    {"operation": "adopt_disks", "execution": execution, "disks": ["home"], "user": user or ""},
                    daemon=record.daemon)
    adopted = result.get("adopted")
    if not isinstance(adopted, list):
        raise RuntimeError("shim did not confirm the disk handover")
    return adopted


def pull_public(name: str, image: str, timeout: float = PULL_TIMEOUT_S) -> None:
    """Fetches `image` as anyone may: with no registry login, so only a public image
    comes, whatever the node is logged in to. A pod's image is pulled so before each of
    its generations, and an image the node holds but no registry serves never runs."""
    with tempfile.TemporaryDirectory(prefix="fleet-docker-") as config:
        pull_image(name, image, timeout, config=config)


# How long connecting to Docker and its first answer may take; a followed log
# then waits as long as the container stays quiet.
DOCKER_API_TIMEOUT_S = 10
# How often the follower records how far it has written.
CURSOR_INTERVAL_S = 1.0
# A follower that fails sooner than this, with no output, retries after a
# backoff that doubles from the first value up to the second.
FOLLOW_STABLE_S = 60
FOLLOW_BACKOFF_S = (30, 900)
# Docker's RFC 3339 timestamp, which `timestamps=1` puts before each line.
_STAMP = re.compile(rb"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)")


def _stamp_ns(raw: bytes) -> int | None:
    match = _STAMP.fullmatch(raw)
    if not match:
        return None
    seconds = calendar.timegm(tuple(int(v) for v in match.groups()[:6]) + (0, 0, 0))
    zone = match.group(8)
    if zone != b"Z":
        seconds -= (1 if zone[:1] == b"+" else -1) * (int(zone[1:3]) * 3600 + int(zone[4:6]) * 60)
    return seconds * 10**9 + int((match.group(7) or b"0").ljust(9, b"0"))


class _DockerConnection(http.client.HTTPConnection):
    """The Docker Engine API over its unix socket."""

    def __init__(self, socket_path: str, timeout: float) -> None:
        super().__init__("localhost", timeout=timeout)
        self.socket_path = socket_path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.socket_path)


# A node log's size before it is rotated, and how many files it keeps with the rotated ones.
NODE_LOG_BYTES = 64 * 2**20
NODE_LOG_FILES = 3


def rotate(path: str) -> None:
    """Moves `path` to `path.1`, `path.1` to `path.2` and so on, dropping the oldest."""
    for index in range(NODE_LOG_FILES - 1, 0, -1):
        source = path if index == 1 else f"{path}.{index - 1}"
        if os.path.exists(source):
            os.replace(source, f"{path}.{index}")


class LogFollower:
    """Appends a container's stdout and stderr to the replica's or pod's node log, the
    file `fleetctl replica logs` and `fleetctl pod logs` read.

    A bridge thread streams the container's log from the Docker daemon the shim
    uses, while the container runs. A cursor file beside the log holds the
    timestamp of the last line written, so a resumed container or a restarted
    bridge appends what follows it. Nothing is
    skipped; after a crash, up to CURSOR_INTERVAL_S of output can appear twice.
    A log that reaches NODE_LOG_BYTES moves to `<log>.1` (and that one to `<log>.2`),
    so a replica's logs take at most NODE_LOG_FILES times that.
    The follower's own failures go to the bridge log, never the node log, and
    never reach the app's health; repeated ones back off (FOLLOW_BACKOFF_S)."""

    def __init__(self, container: str, path: str, socket_path: str = DOCKER_SOCKET) -> None:
        self.container, self.path, self.socket_path = container, path, socket_path
        self.cursor_path = path + ".cursor"
        self.thread: threading.Thread | None = None
        self.failures = 0
        self.retry_at = 0.0

    def ensure(self) -> None:
        """Follows the container unless a follower already does or is backing off."""
        try:
            if (self.thread is None or not self.thread.is_alive()) and time.monotonic() >= self.retry_at:
                self.thread = threading.Thread(target=self.run, daemon=True)
                self.thread.start()
        except Exception as error:
            logging.getLogger(__name__).warning("could not follow the logs of %s: %s", self.container, error)

    def run(self) -> None:
        started, delivered = time.monotonic(), False
        try:
            delivered = bool(self.follow())
        except Exception as error:
            logging.getLogger(__name__).warning("could not follow the logs of %s: %s", self.container, error)
        if delivered or time.monotonic() - started >= FOLLOW_STABLE_S:
            self.failures, self.retry_at = 0, 0.0
        else:
            self.failures += 1
            first, last = FOLLOW_BACKOFF_S
            self.retry_at = time.monotonic() + min(last, first * 2 ** (self.failures - 1))

    def cursor(self) -> int:
        """Nanoseconds since the epoch of the last line written; without a cursor
        file, the log's last write, or 0 for a new log."""
        try:
            with open(self.cursor_path) as file:
                return int(file.read().strip())
        except (OSError, ValueError):
            pass
        try:
            return os.stat(self.path).st_mtime_ns
        except OSError:
            return 0

    def save_cursor(self, stamp: int) -> None:
        temp = f"{self.cursor_path}.{os.getpid()}.tmp"
        with open(temp, "w") as file:
            file.write(f"{stamp}\n")
        os.replace(temp, self.cursor_path)

    def follow(self) -> bool:
        """Streams the container's output into the node log until the stream
        ends, which it does when the container stops. Returns whether any arrived."""
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        cursor = written = self.cursor()
        delivered = False
        query = "follow=1&stdout=1&stderr=1&timestamps=1"
        if cursor:
            query += f"&since={cursor // 10**9}.{cursor % 10**9:09d}"
        connection = _DockerConnection(self.socket_path, DOCKER_API_TIMEOUT_S)
        saved = time.monotonic()
        try:
            connection.request("GET", f"/containers/{self.container}/logs?{query}")
            # The response reads from this socket, even once the connection lets it go.
            stream = connection.sock
            response = connection.getresponse()
            if response.status != 200:
                detail = response.read(500).decode(errors="replace").strip()
                raise RuntimeError(f"Docker answered {response.status}: {detail}")
            stream.settimeout(None)
            log = open(self.path, "ab")
            try:
                for message in self.messages(response):
                    stamp_text, _, line = message.partition(b" ")
                    stamp = _stamp_ns(stamp_text)
                    if stamp is None:
                        stamp, line = written, message
                    elif stamp <= written:
                        continue  # written before the cursor was saved, or before `since`
                    log.write(line)
                    log.flush()
                    delivered, written = True, stamp
                    if log.tell() >= NODE_LOG_BYTES:
                        log.close()
                        rotate(self.path)
                        log = open(self.path, "ab")
                    if time.monotonic() - saved >= CURSOR_INTERVAL_S:
                        self.save_cursor(written)
                        saved = time.monotonic()
            finally:
                log.close()
        finally:
            connection.close()
            if written != cursor:
                self.save_cursor(written)
        return delivered

    @staticmethod
    def messages(response: http.client.HTTPResponse) -> Iterator[bytes]:
        """One log message per item. The shim's containers have no TTY, so Docker
        frames each message with its stream and size; a raw stream is split into lines."""
        if response.getheader("Content-Type") == "application/vnd.docker.raw-stream":
            while line := response.readline(1 << 20):
                yield line
            return
        while len(header := response.read(8)) == 8:
            payload = response.read(int.from_bytes(header[4:], "big"))
            if len(payload) < int.from_bytes(header[4:], "big"):
                return
            yield payload


# The shim's refusals of a request itself: making the same request again cannot help.
PERMANENT_REFUSALS = ("invalid runtime or trust contract", "unsupported runtime or trust requirement")


def permanent_refusal(refusal: ShimRejected) -> bool:
    return any(reason in str(refusal) for reason in PERMANENT_REFUSALS)


class Replica:
    """One bound app replica or pod under the node's supervision (reconcile.Supervisor).

    `launch` makes its execution run, or finds it running; `probe` observes it and keeps
    it going: it resumes an exited container, reconnects the connector and follows the
    logs. A permanent refusal of the launch is kept as `fatal`, and nothing is tried again."""

    fatal: str | None = None

    def __init__(self, spec: AppReplicaSpec) -> None:
        self.spec = spec
        self.launched = False

    def health(self, **fields: Any) -> ReplicaHealth:
        spec = self.spec
        return ReplicaHealth(name=spec.name, spec=spec_hash(spec), executor=ExecutorKind.SHIM, execution=spec.execution,
                             machine=socket.gethostname(), gpus=spec.gpus, fatal=self.fatal, probed_at=time.time(), **fields)

    def launch(self) -> None:
        raise NotImplementedError

    def probe(self) -> ReplicaHealth:
        raise NotImplementedError

    def started(self, health: ReplicaHealth) -> bool:
        """Whether a start of it is done: it is ready."""
        return health.is_ready

    def step(self) -> ReplicaHealth:
        """Launches the replica if it isn't, then probes it. A failure is its health's `error`."""
        if self.fatal is not None:
            return self.health()
        try:
            if not self.launched:
                try:
                    self.launch()
                except ShimRejected as refusal:
                    if not permanent_refusal(refusal):
                        raise
                    self.fatal = str(refusal)
                    logging.getLogger(__name__).warning("shim permanently refused %s: %s", self.spec.name, refusal)
                    return self.health()
                self.launched = True
            return self.probe()
        except Exception as error:
            logging.getLogger(__name__).warning("%s: %s", self.spec.name, error)
            return self.health(error=str(error)[:500])

    def close(self) -> None:
        """Stops what the bridge runs for it; its execution is the shim's."""


class ShimReplica(Replica):
    """A replica that the shim launches from its record's request."""

    def __init__(self, spec: AppReplicaSpec, request: dict[str, Any], capabilities: list[str]) -> None:
        super().__init__(spec)
        self.request, self.capabilities = request, capabilities
        docker = spec.app.runtime.driver == "docker"
        # Only a daemon-managed runtime can be resumed in place; a TEE one only
        # behind a fresh attestation admission.
        self.resumable = spec.cluster.shim_daemon and (docker and "shim-resume-v1" in capabilities
            or spec.app.runtime.driver in TEE_DRIVERS and "shim-resume-tee-v1" in capabilities)
        self.resumes, self.resume_at, self.resumed_at = 0, 0.0, 0.0
        self.logs: LogFollower | None = None
        self.network: subprocess.Popen[bytes] | None = None
        self.port: int | None = None
        self.exit: dict[str, Any] | None = None
        self.idle = False

    def launch(self) -> None:
        spec, docker = self.spec, self.spec.app.runtime.driver == "docker"
        if missing := required_capabilities(spec) - set(self.capabilities):
            raise RuntimeError(f"shim no longer supports the admitted runtime: it lacks {', '.join(sorted(missing))}")
        status = self.start(pull=docker)
        if status.get("state") == "stopped" and self.resumable:
            # Its container exited while nothing watched it (a restart, a reboot): the
            # replayed launch starts nothing, so start that same container again.
            status = self.resume(status, timeout=None)
        state = status.get("state")
        if state not in ("ready", "starting"):
            feature = "runtime-resume-v1" if docker else "runtime-resume-tee-v1"
            reason = ("its container exited and the shim did not start it again" if state == "stopped" and self.resumable
                else f"its container exited; only the persistent shim with {feature} starts it again"
                if state == "stopped" else "its container is missing or failed" if state == "failed" else f"it is {state}")
            raise RuntimeError(f"shim execution of {spec.name} is not running: {reason}; explicit cleanup is required")
        if docker and CONTAINER_NAME.fullmatch(str(status.get("runtime_id"))):
            self.logs = LogFollower(status["runtime_id"], spec.node_log_path())
        self.port = status.get("port") or self.request["driver_options"]["port"]
        if not self.port:
            raise RuntimeError("shim did not report its assigned service port")
        self.start_network()

    def start(self, *, pull: bool) -> dict[str, Any]:
        """Launches the allocation, or replays its launch, which finds the
        container it made and needs no image or registry.

        The shim creates containers with `--pull=never` and records a launch
        before creating its container, so a first launch on a node without the
        image fails having created nothing, and the same launch can be made
        again. Only then is the image pulled, as `docker run` would."""
        name = self.spec.name
        try:
            return self.call({"operation": "launch", "request": self.request})
        except ShimRejected:
            raise  # a definitive refusal; neither a retry nor an image pull can help
        except RuntimeError as error:
            if not pull or image_present(self.spec.app.image):
                raise self.launch_failed(error) from None
        (pull_public if self.spec.app.pods else pull_image)(name, self.spec.app.image)
        try:
            return self.call({"operation": "launch", "request": self.request})
        except ShimRejected:
            raise
        except RuntimeError as error:
            raise self.launch_failed(error) from None

    def launch_failed(self, error: Exception) -> RuntimeError:
        return RuntimeError(f"shim did not launch {self.spec.name} ({error}); if its allocation was stopped or "
                            "deleted, it needs explicit cleanup and a new generation")

    def start_network(self, timeout: float | None = None) -> None:
        spec = self.spec
        if spec.app.services:
            if spec.cluster.shim_daemon:
                # Idempotent: a running connector answers at once.
                self.call({"operation": "network", "execution": spec.execution, "config": spec.cluster.shim_network},
                          timeout=timeout)
                return
            # The Rust shim owns endpoints, grant verification, reconnect and
            # stream drain. The bridge supervises only this local process.
            self.network = subprocess.Popen([spec.cluster.shim_binary, "--state-dir", spec.cluster.shim_state_dir,
                "--node-id", socket.gethostname()], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            assert self.network.stdin is not None
            self.network.stdin.write(json.dumps(to_dict({"operation": "network", "execution": spec.execution,
                "config": spec.cluster.shim_network})).encode())
            self.network.stdin.close()

    def call(self, command: dict[str, Any], timeout: float | None = None) -> dict[str, Any]:
        if command["operation"] != "launch" and self.spec.app.runtime.driver != "docker":
            command = {**command, "driver": self.spec.app.runtime.driver}
        return invoke(self.spec.cluster.shim_binary, self.spec.cluster.shim_state_dir, socket.gethostname(), command,
            daemon=self.spec.cluster.shim_daemon, timeout=timeout)

    def resume(self, status: dict[str, Any], timeout: float | None = RESUME_TIMEOUT_S) -> dict[str, Any]:
        """Start this replica's own exited container again, keeping its state.

        Without this a crashed runtime stays down: the shim never restarts it
        and its routes are gone, so nothing remote can reach it. The shim
        refuses anything but a running allocation's existing container, so a
        stop or delete that raced this probe stays final."""
        now = time.monotonic()
        if now < self.resume_at:
            return status
        self.resumes += 1
        self.resumed_at = now
        first, last = TEE_RESUME_BACKOFF_S if self.spec.app.runtime.driver in TEE_DRIVERS else RESUME_BACKOFF_S
        self.resume_at = now + min(last, first * 2 ** (self.resumes - 1))
        logging.getLogger(__name__).warning("shim runtime for %s exited; resuming it (attempt %d)",
                                            self.spec.name, self.resumes)
        try:
            return self.call({"operation": "resume", "execution": self.spec.execution}, timeout=timeout)
        except ShimPending:
            # A TEE resume outlasts a probe while it is admitted; the shim
            # reports it as starting until it ends.
            logging.getLogger(__name__).info("shim resume of %s continues in the daemon", self.spec.name)
            return {**status, "state": "starting"}
        except (RuntimeError, OSError, ValueError):
            logging.getLogger(__name__).warning("shim resume failed for %s", self.spec.name)
            return status

    def probe(self) -> ReplicaHealth:
        status = self.call({"operation": "inspect", "execution": self.spec.execution})
        if status.get("exit"):
            self.exit = status["exit"]
        if status.get("state") == "stopped" and self.resumable:
            status = self.resume(status)
        if status.get("state") == "ready" and (self.spec.cluster.shim_daemon or
                self.network is not None and self.network.poll() is not None):
            try:
                self.start_network(timeout=RECOVERY_TIMEOUT_S)
            except (RuntimeError, OSError, ValueError):
                # The observed container and repair endpoint remain valid even
                # if re-registering its connector temporarily fails. Router
                # leases independently fence actual reachability.
                logging.getLogger(__name__).warning("shim connector recovery failed for %s", self.spec.name)
        if status.get("state") == "ready" and self.logs is not None:
            # A followed log ends with its container; a resumed one is followed again.
            self.logs.ensure()
        ready = status.get("state") == "ready" and self.application_ready()
        if ready and self.resumes and time.monotonic() - self.resumed_at >= RESUME_STABLE_S:
            self.resumes, self.resume_at = 0, 0.0
        return self.health(port=self.port, management_ready=status.get("state") == "ready", ready=ready, exit=self.exit,
                           idle=ready and self.idle)

    def application_ready(self) -> bool:
        if self.spec.app.service_protocol is ServiceProtocol.HTTP1:
            ok, self.idle = _http_probe(f"http://127.0.0.1:{self.port}{self.spec.app.health_path}")
            return ok
        try:
            with socket.create_connection(("127.0.0.1", self.port), timeout=3):
                return True
        except OSError:
            return False

    def close(self) -> None:
        if self.network is not None and self.network.poll() is None:
            self.network.terminate()


class ProvisionedReplica(Replica):
    """A native OpenShell replica: the shim holds its allocation; private creation
    credentials never reach the bridge."""

    def call(self, operation: str, timeout: float | None = None, **fields: Any) -> dict[str, Any]:
        return invoke(self.spec.cluster.shim_binary, self.spec.cluster.shim_state_dir, socket.gethostname(),
            {"operation": operation, "execution": self.spec.execution, "driver": self.spec.app.runtime.driver, **fields},
            daemon=True, timeout=timeout)

    def launch(self) -> None:
        if self.call("allocate").get("phase") not in NATIVE_RESERVED:
            raise RuntimeError("native allocation requires explicit cleanup")

    def started(self, health: ReplicaHealth) -> bool:
        """Its start is done once the shim holds its allocation: its compute and its
        readiness are the owner's to bring about."""
        return health.allocation_reserved or health.is_ready

    def probe(self) -> ReplicaHealth:
        status = self.call("inspect")
        if self.spec.app.services and status.get("platform_ready"):
            try:
                self.call("network", timeout=RECOVERY_TIMEOUT_S, config=self.spec.cluster.shim_network)
            except (RuntimeError, OSError, ValueError):
                logging.getLogger(__name__).warning("native shim connector recovery failed for %s", self.spec.name)
        # A local health verdict is independent of connector registration.
        # Fleet joins it with authenticated gateway policy readiness.
        ready = bool(self.spec.app.services and status.get("platform_ready") and status.get("application_ready"))
        return self.health(ready=ready, native_observation_base64=status.get("native_observation_base64"),
                           allocation_reserved=status.get("phase") in NATIVE_RESERVED)


# The phases of a native allocation that hold its reservation.
NATIVE_RESERVED = ("reserved", "authorizing", "dispatched", "created")


def replica(record: Allocation, spec: AppReplicaSpec, capabilities: list[str]) -> Replica:
    """The runtime that supervises `record`'s execution of `spec`."""
    if spec.app.native_access:
        return ProvisionedReplica(spec)
    return ShimReplica(spec, record.request or launch_request(spec), capabilities)


def daemon_config(path: Path) -> ControlPlaneConfig:
    """Service bootstrap reads only its own settings; bad app entries remain
    repairable through the node's control connection."""
    import yaml
    from .model import from_dict
    data = yaml.safe_load(path.read_text()) or {}
    if not isinstance(data, dict):
        raise ValueError("apps.yaml must contain a mapping")
    return from_dict(ControlPlaneConfig, {key:data[key] for key in
        ("shim_binary", "shim_state_dir", "shim_daemon", "shim_openshell", "shim_machine_labels", "shim_tee",
         "shim_disk_helper") if key in data})


def daemon_options(config: ControlPlaneConfig) -> dict[str, Any]:
    options: dict[str, Any] = {"machine": machine_options(config)} if config.shim_machine_labels or config.shim_tee else {}
    if config.shim_disk_helper is not None:
        options["disks"] = {"helper": config.shim_disk_helper}
    if config.shim_openshell is None:
        return options
    native = to_dict(config.shim_openshell)
    # Preserve the running provisioning-only companion's configuration digest.
    if native["supervisor_image"] is None:
        del native["supervisor_image"]
    return {**options, "openshell": native}


def machine_options(config: ControlPlaneConfig) -> dict[str, Any]:
    # The CPU overcommit opt-in is the bridge's to enforce, not the shim's: the running
    # shim's machine configuration, and its digest, stay as they are.
    tee = {k: v for k, v in to_dict(config.shim_tee).items() if k != "allow_cpu_overcommit"} if config.shim_tee else None
    return {"labels": config.shim_machine_labels, **({"tee": tee} if tee is not None else {})}


def check_machine(config: ControlPlaneConfig, value: dict[str, Any]) -> None:
    actual = value.get("machine_config_sha256")
    # Old companions remain compatible only when no machine selection was requested.
    if actual is None and not config.shim_machine_labels and not config.shim_tee:
        return
    encoded = json.dumps(machine_options(config), sort_keys=True,
        separators=(",", ":"), ensure_ascii=False).encode()
    if actual != hashlib.sha256(encoded).hexdigest():
        raise RuntimeError("running shim machine settings differ; reconcile the companion explicitly before starting the node")


def check_openshell(config: ControlPlaneConfig, value: dict[str, Any]) -> None:
    expected = None
    if config.shim_openshell is not None:
        encoded = json.dumps(daemon_options(config)["openshell"], sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        expected = hashlib.sha256(encoded).hexdigest()
        if "openshell-provisioning-v1" not in value.get("features", []):
            raise RuntimeError("running shim does not support native OpenShell provisioning")
    if value.get("openshell_config_sha256") != expected:
        raise RuntimeError("running shim OpenShell settings differ; reconcile the companion explicitly before starting the node")


def check_daemon(config: ControlPlaneConfig, wait_seconds: float = 0) -> dict[str, Any] | None:
    """The running companion's capabilities, once they match `config`; None without one."""
    if not config.shim_daemon:
        return None
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            value = daemon_call(config.shim_state_dir, socket.gethostname(), {"operation":"capabilities"}, timeout=5)
            break
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(.2)
    if value.get("protocol") != 1 or "runtime-daemon-v1" not in value.get("features", []):
        raise RuntimeError("running shim has an incompatible protocol; node was not changed")
    check_openshell(config, value)
    check_machine(config, value)
    return value


def check(path: Path, wait_seconds: float = 0, *, network: bool = False) -> list[str]:
    """The `check` operation. The node-wide settings must load the way the node's report
    reads them, and a persistent companion must match them. A bad app entry is a warning:
    node startup runs this check, and an agent that stays offline cannot have that entry
    fixed or disabled through the scheduler. A tunnel helper that shim cannot use withdraws
    only the network capabilities, so those problems are also returned as warnings, or
    raised with `network`."""
    import yaml
    from .model import AppsConfig, from_dict
    data = yaml.safe_load(path.read_text()) or {}
    if not isinstance(data, dict):
        raise ValueError("apps.yaml must contain a mapping")
    config = from_dict(ControlPlaneConfig, {k: v for k, v in data.items() if k != "apps"})
    warnings = []
    try:
        AppsConfig.parse(data, validate_launch=False)
    except (ValueError, TypeError, KeyError, AttributeError) as error:
        warnings.append(f"apps.yaml: {error}; the node still starts, so the entry can be fixed or disabled "
                        "through the scheduler")
    value = check_daemon(config, wait_seconds)
    helper = config.shim_network.tunnel_binary if config.shim_network else None
    needed = {}
    if helper is not None:
        needed["chisel-network-v1"] = "tunnel_binary"
    if config.shim_network and config.shim_network.relays:
        needed[RELAYS_FEATURE] = "relays"
    if not needed:
        return warnings
    problems = []
    reason = None if helper is None else _helper_problem(helper) if os.path.isabs(helper) else "not an absolute path"
    if reason:
        problems.append(f"shim_network.tunnel_binary {helper}: {reason}; it must be an absolute path "
            "to a regular executable that group and others cannot write")
    features: Any = []
    try:
        if value is None and config.shim_binary and os.path.isabs(config.shim_binary):
            # A per-call shim answers for itself, the way capabilities() asks it.
            value = json.loads(subprocess.run([config.shim_binary, "--capabilities"],
                capture_output=True, timeout=5, check=True).stdout)
        features = value.get("features") if isinstance(value, dict) else []
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        # Say why: a shim that cannot answer is not one that lacks the feature.
        problems.append(f"could not ask {config.shim_binary} for its capabilities ({error}), so "
                        + " and ".join(f"{feature}, which {setting} needs," for feature, setting in needed.items())
                        + " is unconfirmed")
    else:
        for feature, setting in needed.items():
            if not isinstance(features, list) or feature not in features:
                problems.append(f"the running shim does not report {feature}, which {setting} needs")
    if not problems:
        return warnings
    message = "; ".join(problems) + "; the node withdraws its network capabilities until this is fixed"
    if network:
        raise RuntimeError(message)
    return warnings + [message]


def main() -> None:
    """Installer/service entry points use the existing apps.yaml exclusively."""
    import argparse
    import sys

    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=["check", "serve", "socket"])
    parser.add_argument("--apps", required=True)
    parser.add_argument("--wait-seconds", type=float, default=0)
    parser.add_argument("--network", action="store_true", help="check only: fail instead of warning when "
        "shim_network.tunnel_binary is not an absolute regular executable that group and others cannot write, "
        "or the running shim does not report what tunnel_binary or relays need")
    args = parser.parse_args()
    if args.operation == "check":
        try:
            warnings = check(Path(args.apps), args.wait_seconds, network=args.network)
        except Exception as error:
            raise SystemExit(f"shim check failed: {error}") from None
        for warning in warnings:
            print(f"WARNING: {warning}", file=sys.stderr)
        return
    config = daemon_config(Path(args.apps))
    if not config.shim_daemon:
        if args.operation == "serve":
            parser.error("shim_daemon must be enabled in apps.yaml")
        return
    if args.operation == "socket":
        if config.shim_openshell is not None:
            check_daemon(config, args.wait_seconds)
            if "shim-openshell-provisioning-v1" not in capabilities(config):
                raise RuntimeError("running companion does not support durable native allocations")
            print(Path(config.shim_state_dir) / "control.sock")
        return
    if args.operation == "serve":
        options = daemon_options(config)
        command = [config.shim_binary, "--serve", "--state-dir", config.shim_state_dir,
            "--node-id", socket.gethostname()]
        if options:
            command += ["--options", json.dumps(options)]
        os.execv(config.shim_binary, command)


if __name__ == "__main__":
    main()
