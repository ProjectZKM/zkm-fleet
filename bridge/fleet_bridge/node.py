"""Execution adapter for one machine. Stdio carries typed commands and metadata to
fleet-node; the adapter has no HTTP API or user tokens. Every workload runs through
the shim: the node ledger holds its resources, and the supervisor and job runners in
this process watch it.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import functools
import glob
import json
import logging
import os
import re
import shutil
import socket
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml

from . import reconcile, jobs, shim
from .ledger import Capacity, Claim, Ledger, Need, NoRoom
from .pods import FULL_LISTING_EVERY, Pod, Pods, changed, launch_spec
from .model import (AppReplicaSpec, AppSpec, AppsConfig, Batch, ControlPlaneConfig, JobSpec, JobState, JobStatus,
                    PodShape, Mount, RuntimeInstance)

log = logging.getLogger(__name__)


def private_environment(entry: dict[str, Any]) -> dict[str, str]:
    return {rule['bearer_env']: f"@fleet-local-env:{rule['bearer_env']}"
            for rule in entry.get('ingress', {}).values() if rule.get('bearer_env')}


def local_settings(current: dict[str, Any], changes: dict[str, Any]) -> dict[str, Any]:
    """Resolve reported credential references only against this node's config."""
    target = {**current, **changes}
    if 'env' in changes:
        env = dict(changes['env'])
        for key, reference in private_environment(target).items():
            if env.get(key) == reference:
                value = current.get('env', {}).get(key)
                if not value or value == reference:
                    raise ValueError('node-local ingress credential is unavailable')
                env[key] = value
        changes = {**changes, 'env': env}
    return changes


def validate_entry(data: dict[str, Any], entry: dict[str, Any]) -> None:
    # Validate against this node before writing; no admitted command may poison
    # the next heartbeat. Other entries need not be launchable to repair one.
    reconcile.load_apps({**data, 'apps': [entry]})


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as file:
        json.dump(value, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)


# How long a restarted node's first report waits for the first probe of what it adopted.
FIRST_STEP_S = 8


def read_json(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return default


def job_settled(directory: Path) -> bool:
    """Whether a job has ended for good and the scheduler has its last report. It reads as
    little as that takes: a node keeps every job's directory."""
    try:
        lease = read_json(directory / ".fleet-lease.json", {"lease": "imported"})["lease"]
        return ((directory / f".fleet-reported-{lease}").exists()
                and JobState(read_json(directory / "status.json", {})["state"]).terminal)
    except (OSError, ValueError, KeyError, TypeError):
        return False


def job_gone(jobs_dir: Path, ident: str) -> bool:
    """Whether no container of a job runs."""
    return shim.JobRun(str(jobs_dir / ident)).gone()


def _entry(root: Any, section: str, name: str) -> Any:
    """The `apps` entry named `name`, or the `batches` value under key `name`."""
    node = next((v for k, v in root.value if k.value == section), None) if root else None
    if isinstance(node, yaml.SequenceNode):
        return next((e for e in node.value if any(k.value == "name" and v.value == name for k, v in e.value)), None)
    if isinstance(node, yaml.MappingNode):
        return next((v for k, v in node.value if k.value == name), None)
    return None


def set_fields(path: Path, section: str, name: str, fields: dict[str, Any]) -> None:
    """Writes `fields` into one `apps` entry or `batches` value, keeping every other line
    as written. A value is written in YAML flow style (JSON), so maps and lists fit on its line."""
    text = path.read_text()
    for key, setting in fields.items():
        entry = _entry(yaml.compose(text), section, name)
        if not isinstance(entry, yaml.MappingNode):
            raise ValueError(f"{section}: no entry {name}")
        name_node, value = next(((k, v) for k, v in entry.value if k.value == key), (None, None))
        written = json.dumps(setting)
        if value is not None:
            # A block value runs on to the next key; it ends with its last line of content.
            end = offset = value.start_mark.index
            for line in text[offset:value.end_mark.index].splitlines(keepends=True):
                offset += len(line)
                if _is_content(line):
                    end = offset - (1 if line.endswith("\n") else 0)
            start = value.start_mark.index
            if isinstance(value, yaml.CollectionNode) and not value.flow_style:
                # A block list or map starts on the next line, and a list's items may sit at
                # the key's own indentation, so the new value goes right after the key's colon.
                colon = text.index(":", name_node.end_mark.index) + 1
                rest = text[colon:text.index("\n", colon)].strip()
                written = " " + written + (f"  {rest}" if rest else "")
                start = colon
            text = text[:start] + written + text[end:]
        elif entry.flow_style:
            position = entry.end_mark.index - 1
            text = text[:position] + f", {key}: {written}" + text[position:]
        else:
            position = entry.start_mark.index
            text = text[:position] + f"{key}: {written}\n" + " " * entry.start_mark.column + text[position:]
    # The file is replaced only with text that reads back as the values asked for.
    try:
        data = (yaml.safe_load(text) or {}).get(section)
    except yaml.YAMLError as error:
        raise ValueError(f"{section}: writing {', '.join(fields)} into {name} would break {path.name}: {error}")
    got = (next((e for e in data if isinstance(e, dict) and e.get("name") == name), None)
           if isinstance(data, list) else (data or {}).get(name))
    if not isinstance(got, dict) or any(got.get(k) != v for k, v in fields.items()):
        raise ValueError(f"{section}: {name} doesn't read back {', '.join(fields)} as written")
    _replace(path, text)


def _replace(path: Path, text: str) -> None:
    temporary = path.with_suffix(".node-tmp")
    with temporary.open("w") as file:
        file.write(text)
        file.flush()
        os.fsync(file.fileno())
    os.chmod(temporary, path.stat().st_mode & 0o777)
    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _is_content(line: str) -> bool:
    return bool(line.strip()) and not line.lstrip().startswith("#")


# How many removal backups a configuration file keeps beside it; each is the whole file.
REMOVAL_BACKUPS = 5


def remove_entry(path: Path, section: str, name: str) -> bool:
    """Removes one `apps` entry or `batches` key from a configuration file and keeps
    every other line as written, with the comment lines directly above the entry. The
    previous file stays as <file>.removed-<UTC time>, the newest REMOVAL_BACKUPS of them.
    False when there is no such entry."""
    text = path.read_text()
    root = yaml.compose(text)
    node = next((v for k, v in root.value if k.value == section), None) if root else None
    if isinstance(node, yaml.SequenceNode) and not node.flow_style:
        found = next(((e, e) for e in node.value
                      if any(k.value == "name" and v.value == name for k, v in e.value)), None)
    elif isinstance(node, yaml.MappingNode) and not node.flow_style:
        found = next(((k, v) for k, v in node.value if k.value == name), None)
    else:
        found = None
    if found is None:
        return False
    first, last = found
    start = text.rfind("\n", 0, first.start_mark.index) + 1
    while start > 0:
        above = text.rfind("\n", 0, start - 1) + 1
        line = text[above:start - 1]
        if not line.lstrip().startswith("#"):
            break
        start = above
    # An entry's node runs on to the next entry; it ends with its last line of content.
    end = offset = start
    for line in text[start:last.end_mark.index].splitlines(keepends=True):
        offset += len(line)
        if _is_content(line):
            end = offset
    if last.end_mark.column and not text[end - 1:end] == "\n":
        end = text.find("\n", end) + 1 or len(text)
    remaining = text[:start] + text[end:]
    if (yaml.safe_load(remaining) or {}).get(section) is None:
        # Removing the last entry would leave the section null; keep it an empty collection.
        key = next(k for k, _ in yaml.compose(remaining).value if k.value == section)
        line_end = remaining.find("\n", key.end_mark.index)
        line_end = len(remaining) if line_end < 0 else line_end
        remaining = remaining[:key.end_mark.index] + (": []" if isinstance(node, yaml.SequenceNode) else ": {}") + remaining[line_end:]
    shutil.copy2(path, path.with_name(f"{path.name}.removed-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"))
    _replace(path, remaining)
    backup = re.compile(re.escape(path.name) + r"\.removed-\d{8}T\d{6}Z")
    for old in sorted(p for p in path.parent.iterdir() if backup.fullmatch(p.name))[:-REMOVAL_BACKUPS]:
        old.unlink(missing_ok=True)
    return True


def append_entry(path: Path, section: str, entry: dict[str, Any]) -> None:
    """Appends one entry to an `apps` list, keeping every other line as written. The entry
    goes on one line in YAML flow style, under a block list, an empty list or a missing key.
    It follows the list's last entry, so keys after the list stay after it."""
    text = path.read_text()
    root = yaml.compose(text)
    node = next((v for k, v in root.value if k.value == section), None) if root else None
    item = f"- {json.dumps(entry)}\n"
    if isinstance(node, yaml.SequenceNode) and node.value and not node.flow_style:
        last = node.value[-1]
        end = offset = last.start_mark.index
        for line in text[offset:last.end_mark.index].splitlines(keepends=True):
            offset += len(line)
            if _is_content(line):
                end = offset
        if not text[:end].endswith("\n"):
            # The last entry ends mid-line, as a one-line flow entry does: the new one goes
            # after the rest of that line, or after a newline added at the end of the file.
            newline = text.find("\n", end)
            if newline < 0:
                text, end = text + "\n", len(text) + 1
            else:
                end = newline + 1
        text = text[:end] + " " * (last.start_mark.column - 2) + item + text[end:]
    elif isinstance(node, yaml.SequenceNode) and not node.value:
        text = text[:node.start_mark.index].rstrip(" ") + "\n  " + item + text[node.end_mark.index:]
    elif node is None and root is not None:
        text = text if text.endswith("\n") or not text else text + "\n"
        text += f"{section}:\n  " + item
    else:
        raise ValueError(f"{section}: must be a list to add an entry to")
    _replace(path, text)

def _holds(outer: str, inner: str) -> bool:
    """Whether directory `outer` is `inner` or holds it."""
    return os.path.commonpath([outer, inner]) == outer


def app_holder(name: str) -> str:
    """A replica's or pod's run in the node ledger, by its replica name."""
    return f"pod:{name}" if "@" in name else f"app:{name}"


MAX_PROOF_RECORDS = 64
PROOF_STATES = ("succeeded", "failed")
PROOF_KINDS = ("core", "compressed", "groth16", "plonk", "compress_to_groth16")


def proof_record(entry: str, path: Path) -> dict[str, Any] | None:
    """The report in `path` as the heartbeat carries it, or None when it is none: a JSON
    object of at most 4 KiB with an id, a state, a kind and counts. The scheduler checks
    the rest."""
    try:
        with path.open("rb") as f:
            report = json.loads(f.read(4097))
    except (OSError, ValueError):
        return None
    count = lambda v: type(v) is int and 0 <= v < 2**63
    name = lambda v, n: isinstance(v, str) and re.fullmatch(r"[A-Za-z0-9_.+-]{1,%d}" % n, v) is not None
    if (not isinstance(report, dict) or not name(report.get("id"), 128)
            or report.get("state") not in PROOF_STATES or report.get("kind") not in PROOF_KINDS
            or not all(count(report.get(k)) for k in ("cycles", "prove_ms", "finished_ms"))
            or not all(report.get(k) is None or name(report[k], n) for k, n in (("program", 64), ("ziren", 32)))):
        return None
    return {"entry": entry, **{k: report[k] for k in ("id", "state", "kind", "program", "ziren", "cycles", "prove_ms", "finished_ms")
                               if report.get(k) is not None}}


class NodeExecutor:
    def __init__(self, apps: str, batches: str, jobs_dir: str, *, capacity: Capacity | None = None) -> None:
        self.apps_file, self.batches, self.jobs_dir = Path(apps), batches, Path(jobs_dir)
        self.journal = self.jobs_dir / ".node" / "commands"
        self.journal.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.running: set[str] = set()
        self.resource_locks: dict[str, threading.Lock] = {}
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=4)
        self.apps_lock = threading.Lock()
        self.runtimes = shim.RuntimeBook(self.jobs_dir / ".node" / "runtimes")
        cluster = self.config().cluster
        self.ledger = Ledger(self.jobs_dir / ".node" / "claims", capacity or Capacity.detect(cluster))
        self.supervisor = reconcile.Supervisor()
        self.pods = Pods(self.jobs_dir / ".node" / "pods")
        # Job directories with nothing left to report, by the modification time each had then.
        self.settled: dict[str, int] = {}
        # The report files in the last report, by ENTRY/ID: each is deleted once acknowledged.
        self.proof_files: dict[str, Path] = {}
        # Set when a command finishes, so its result is reported without waiting.
        self.finished = threading.Event()
        # Reports this session; the first, and one in FULL_LISTING_EVERY, lists every pod.
        self.reports = 0
        # Replicas admitted and being started: started, though the supervisor may not hold them yet.
        self.starting: set[str] = set()

    def config(self) -> AppsConfig:
        return reconcile.load_apps(yaml.safe_load(self.apps_file.read_text()) or {}, validate_launch=False)

    def resource_lock(self, key: str) -> threading.Lock:
        with self.lock:
            return self.resource_locks.setdefault(key, threading.Lock())

    def cleanup(self, job: jobs.JobDirectory) -> bool:
        # There is only one execution machine: this node's shim holds the job's run.
        if jobs._going(job.id) or not job_gone(self.jobs_dir, job.id):
            return False
        self.ledger.release(jobs.holder(job.id))
        return True

    def receive(self, command: dict[str, Any]) -> None:
        ident = command["id"]
        if not jobs._inside(str(self.journal / ident), [str(self.journal)]) or not ident or "/" in ident or ".." in ident:
            raise ValueError("invalid command id")
        if command["operation"] in (2, 3):
            p = command["parameters"]
            write_json(self.jobs_dir / ".node" / "stops" / f"{p['id']}-{p['lease']}.json", {"operation": command["operation"]})
        with self.lock:
            existing = read_json(self.journal / f"{ident}.json")
            if existing and existing["command"] != command:
                raise ValueError("command id reused with different parameters")
            if existing and existing.get("done") or ident in self.running:
                return
            write_json(self.journal / f"{ident}.json", {"command": command, "done": False})
            self.running.add(ident)
        self.pool.submit(self.execute, command)

    def execute(self, command: dict[str, Any]) -> None:
        params = command["parameters"]
        pod = params.get("pod") or {}
        key = (params.get("id") or (params.get("app") or params.get("entry") or params.get("batch") or {}).get("name")
               or (f"{pod.get('app')}@{pod.get('key')}" if pod else None) or command["id"])
        result: Any = {"cleaned": False}
        error = None
        try:
            with self.resource_lock(key):
                operation = command["operation"]
                if operation == 1:
                    result = self.launch(params)
                elif operation in (2, 3):
                    result = self.stop(params, preempt=operation == 3)
                elif operation == 4:
                    with self.apps_lock:
                        result, then = self.admit_app(params, command["id"])
                    # A stop waits out its replicas' stop grace and a start until they are
                    # ready; other apps' changes needn't wait for either.
                    then()
                elif operation == 7:
                    with self.apps_lock:
                        result, then = self.app(params)
                    # Deleting files can take long; other app changes needn't wait for it.
                    result.update(then())
                elif operation == 8:
                    result = self.set_pod(params, command["id"])
                else:
                    raise ValueError("unsupported node operation")
        except BaseException as e:
            error = str(e)
            ident = params.get("id")
            if ident:
                try:
                    job = jobs.JobDirectory(str(self.jobs_dir), ident)
                    result = {"cleaned": self.cleanup(job), **({"no_room": True} if isinstance(e, NoRoom) else {})}
                except (jobs.NotFound, FileNotFoundError):
                    result = {"cleaned": not jobs._going(ident) and job_gone(self.jobs_dir, ident)}
                except BaseException:
                    pass
            log.exception("node command failed: %s", command["id"])
        finally:
            with self.lock:
                write_json(self.journal / f"{command['id']}.json", {"command": command, "done": True, "result": result, "error": error})
                self.running.discard(command["id"])
            self.finished.set()

    def launch(self, p: dict[str, Any]) -> dict[str, Any]:
        ident, lease = p["id"], p["lease"]
        if not ident or "/" in ident or ".." in ident or not lease or "/" in lease:
            raise ValueError("invalid execution id")
        if (self.jobs_dir / ".node" / "stops" / f"{ident}-{lease}.json").exists():
            raise ValueError("execution lease was stopped before launch")
        directory = self.jobs_dir / ident
        lease_file = directory / ".fleet-lease.json"
        previous = read_json(lease_file)
        if previous:
            job = jobs.JobDirectory(str(self.jobs_dir), ident)
            if previous["lease"] != lease:
                if job.status().state is not JobState.PREEMPTED or not self.cleanup(job):
                    raise ValueError("another execution lease is still present")
                jobs.requeue_job(str(self.jobs_dir), ident)
            elif job.status().state.terminal or jobs._going(ident):
                return {"id": ident, "lease": lease}
            elif job.status().started_at is not None or not job_gone(self.jobs_dir, ident):
                raise ValueError("execution is uncertain; refusing to relaunch")
        request = p["request"]
        if "code" in request:
            raise ValueError("job inputs must be prepared by the app owner in storage")
        policy = Batch.load(p["policy"])
        cluster = shim.daemon_config(self.apps_file)
        if shim.BATCH_CAPABILITY not in shim.capabilities(cluster):
            raise ValueError("this node's shim does not run batch jobs")
        if policy.namespace != p["namespace"] or request.get("nodes", 1) != 1:
            raise ValueError("invalid local execution scope")
        directory.mkdir(parents=True, exist_ok=True)
        job = jobs.JobDirectory(str(self.jobs_dir), ident, must_exist=False)
        os.makedirs(job.out, exist_ok=True)
        mounts = [Mount.parse(m) for m in request.get("mount", [])]
        # Batch policy is supplied by the scheduler, but these host resources are
        # never batch storage, even in a previously accepted or stale launch.
        protected = [os.path.realpath(root) for root in (
            self.jobs_dir, self.apps_file.parent, "/dev", "/proc", "/sys", "/run",
            "/var/run", "/var/lib/docker", "/var/lib/containerd",
        )]
        for mount in mounts:
            real = os.path.realpath(mount.path)
            if not jobs._inside(real, policy.allow) or any(os.path.commonpath([real, root]) in (real, root) for root in protected):
                raise ValueError("mount outside allowed roots or overlaps fleet state")
            if not os.path.exists(real):
                raise ValueError("mount is missing on this machine")
            if not (os.path.isfile(real) or os.path.isdir(real)):
                raise ValueError("batch mounts must be regular files or directories")
        spec = JobSpec(id=ident, owner=p["owner"], namespace=p["namespace"], tag=p.get("tag"),
            batch=p["batch"], policy=policy, command=request["command"], gpus=request["gpus"], cpus=request["cpus"],
            out=job.out, mounts=mounts, env=dict(e.split("=", 1) for e in request.get("env", []) if "=" in e),
            log=request.get("log"), workdir=request.get("workdir"),
            gpu_mem_gb=request.get("gpu_mem", 0), vram_wait_s=request.get("vram_wait", 1800),
            retry=request.get("retry", 0), restart_on_oom=request.get("restart_on_oom", 0), nodes=1)
        roots = [m.path for m in mounts] + [job.out]
        if spec.workdir and not jobs._inside(spec.expand(spec.workdir), roots):
            raise ValueError("workdir outside job mounts")
        if spec.log and not jobs._inside(spec.log, [m.path for m in mounts if m.mode.value == "rw"] + [job.out]):
            raise ValueError("log outside writable job mounts")
        spec.write(job.spec_path)
        if not os.path.isfile(job.status_path):
            JobStatus(id=ident, state=JobState.QUEUED, namespace=p["namespace"], tag=p.get("tag"), priority=policy.priority,
                submitted_at=p["submitted_at"], gpus_requested=spec.gpus, cpus=spec.cpus, launch_pending=True).write(job.status_path)
        write_json(lease_file, {"lease": lease})
        try:
            claim = self.ledger.claim(jobs.holder(ident), jobs.need(spec))
        except NoRoom as error:
            # Nothing was claimed or started: the scheduler queues the job again.
            job.update(state=JobState.PREEMPTED, launch_pending=False, error=str(error))
            raise
        except ValueError as error:
            job.update(state=JobState.FAILED, launch_pending=False, finished_at=time.time(), error=f"local capacity changed: {error}")
            raise
        # One runner per job: a replayed launch starts nothing.
        try:
            jobs.runners.start(jobs.JobRunner(spec, job.path, cluster, claim.gpus))
        except BaseException:
            if not jobs._going(ident):
                job.update(state=JobState.FAILED, launch_pending=False, finished_at=time.time(), error="runner launch failed")
                self.ledger.release(jobs.holder(ident))
            raise
        return {"id": ident, "lease": lease}

    def stop(self, p: dict[str, Any], preempt: bool) -> dict[str, Any]:
        if not (self.jobs_dir / p["id"]).exists():
            if jobs._going(p["id"]) or not job_gone(self.jobs_dir, p["id"]):
                raise ValueError("execution exists without a local record")
            return {"cleaned": True, "state": "cancelled"}
        job = jobs.JobDirectory(str(self.jobs_dir), p["id"])
        lease = read_json(Path(job.path) / ".fleet-lease.json", {"lease": "imported"})["lease"]
        if lease != p["lease"]:
            raise ValueError("stale execution lease")
        state = job.status().state
        if not state.terminal and state is not JobState.PREEMPTED:
            if preempt:
                jobs.preempt(str(self.jobs_dir), p["id"], "control-plane preemption")
            else:
                jobs.cancel(str(self.jobs_dir), p["id"])
        if not self.cleanup(job) and state.terminal:
            jobs._end_runner(job.id)
            shim.JobRun(job.path).stop(job.spec().policy.stop_timeout_s)
        return {"cleaned": self.cleanup(job), "state": job.status().state.value}

    def set_app(self, p: dict[str, Any], command_id: str | None = None) -> dict[str, Any]:
        """Starts or stops an app's replicas as apps.yaml configures them; the scheduler
        writes that configuration (enabled state, resources, settings) with NODE_OPERATION_APP
        first. A stop removes every replica of the app, also one beyond its configured
        count, and confirms its containers are gone."""
        result, start = self.admit_app(p, command_id)
        start()
        return result

    def admit_app(self, p: dict[str, Any], command_id: str | None = None) -> tuple[dict[str, Any], Any]:
        """`set_app` in two parts: what is checked and changed against the node's
        configuration and its running replicas, and a function, run after the
        configuration lock, that stops the replicas the change leaves (all of them for a
        disable) and starts the ones admitted here, returning once they are gone and ready.
        An app with pods runs no replicas: a disable stops its pods."""
        app = p["app"]
        cfg = self.config()
        configured = next((a for a in cfg.apps if a.name == app["name"]), None)
        if configured is None:
            raise ValueError(f"{app['name']} is not configured on this node")
        if (configured.namespace != app.get("namespace_ref", app["namespace"]) or configured.app != app.get("app")
                or configured.elf_id != (app.get("elf_id") or "").lower()):
            raise ValueError("app scope differs from configured scope")
        if app.get("kind") != configured.kind.value or app.get("tag") != configured.tag:
            raise ValueError("app kind or tag differs from configured scope")
        if not p["disabled"] and app.get("runtime") != configured.runtime.dump():
            raise ValueError("runtime selection differs from the admitted command")
        if configured.pods is not None:
            if p["disabled"]:
                return {"cleaned": True, "disabled": True}, lambda: self._stop_pods(configured.name)
            if configured.disabled:
                raise ValueError(f"{configured.name} is disabled in apps.yaml")
            return {"disabled": False, "ready": True}, lambda: None
        supervised = [n for n in self.supervisor.names()
                      if n.rpartition("-")[0] == configured.name and n.rpartition("-")[2].isdigit()]
        if p["disabled"]:
            stopped = sorted(set(supervised) | {f"{configured.name}-{i}" for i in range(configured.replicas)})
            return {"cleaned": True, "disabled": True}, lambda: self._remove_replicas(stopped)
        if configured.disabled:
            raise ValueError(f"{configured.name} is disabled in apps.yaml")
        reconcile.check_anchor(configured)
        cfg.validate_launch(configured)
        if configured.cpu_limit is not None and configured.runtime.driver in shim.TEE_DRIVERS:
            # A TEE node's CPUs are its confidential VM's vCPUs, fixed when it boots.
            if configured.cpu_limit > self.ledger.capacity.cpus + 1e-9:
                raise ValueError(f"cpu_limit {configured.cpu_limit} exceeds this TEE node's "
                                 f"{self.ledger.capacity.cpus:g} CPUs, its confidential VM's")
        replicas = [s for s in reconcile.replica_specs(cfg).values() if s.app.name == configured.name]
        beyond = [n for n in supervised if n not in {s.name for s in replicas}]
        capabilities = shim.capabilities(cfg.cluster)
        revision = shim.LAUNCH_REVISION if shim.ISOLATION_CAPABILITY in capabilities else 2
        admitted = []
        for spec in replicas:
            if (running := self.supervisor.running(spec.name)) is not None:
                if shim.spec_hash(running.spec) == shim.spec_hash(spec):
                    # The admitted replica is started. Making it ready is its runtime's
                    # work, and what it runs stays until it is stopped.
                    continue
                raise ValueError("shim execution differs from the admitted one; retained until explicit cleanup")
            if missing := shim.required_capabilities(spec) - set(capabilities):
                raise ValueError(f"node does not support the selected shim runtime: it lacks {', '.join(sorted(missing))}")
            admitted.append(self._bind(spec, command_id, revision, app_holder(spec.name), reconcile.need(spec)))

        def start() -> None:
            self._remove_replicas(beyond)
            names = {spec.name for spec in admitted}
            with self.lock:
                self.starting |= names
            try:
                for spec in admitted:
                    record = self.runtimes.read(spec.name)
                    assert record is not None
                    self.supervisor.start(shim.replica(record, spec, capabilities), wait=spec.app.ready_timeout_s)
            finally:
                with self.lock:
                    self.starting -= names
        return {"disabled": False, "ready": not configured.native_access}, start

    def _bind(self, spec: AppReplicaSpec, command_id: str | None, revision: int, holder: str, need: Need) -> AppReplicaSpec:
        """Claims `need` for `holder` and binds the next generation of `spec` with the GPUs
        claimed. A bind that fails leaves no claim behind unless an allocation holds it."""
        claim = self.ledger.claim(holder, need)
        try:
            return self.runtimes.bind(replace(spec, gpus=claim.gpus), command_id, revision=revision)
        except BaseException:
            record = self.runtimes.read(spec.name)
            if record is None or record.cleaned:
                self.ledger.release(holder)
            raise

    def _remove_replicas(self, names: list[str]) -> None:
        for name in names:
            # Cleaning an allocation that is cleaned, or one that was never made, does nothing.
            self.supervisor.stop(name, cleanup=functools.partial(self._clean, name))

    def _clean(self, name: str) -> None:
        """Removes a replica's or pod's generation, then what it holds of the node."""
        self.runtimes.cleanup(name)
        self.ledger.release(app_holder(name))

    # ── pods ───────────────────────────────────────────────────────────────

    def set_pod(self, p: dict[str, Any], command_id: str) -> dict[str, Any]:
        """NODE_OPERATION_SET_POD: runs, stops or deletes one pod of an app
        with pods. A start registers the pod's new generation with the supervisor, which
        launches it; the reports carry how that goes."""
        app, key, desired = p["pod"]["app"], p["pod"]["key"], p["desired"]
        if desired not in ("running", "stopped", "deleted"):
            raise ValueError("a pod's desired state is running, stopped or deleted")
        env_once = p.get("env_once") or {}
        if env_once and desired != "running":
            raise ValueError("env_once goes with a start only")
        pod = self.pods.read(app, key)
        if desired == "deleted":
            if pod is not None:
                self._delete_pod(pod)
            return {"pod": key, "deleted": True}
        record = self.runtimes.read(f"{app}@{key}")
        if pod is not None and record is not None and record.execution.lease_id == command_id:
            # This command was carried out before the bridge restarted.
            return self._pod_result(pod)
        cfg = self.config()
        entry = next((a for a in cfg.apps if a.name == app), None)
        if entry is None or entry.pods is None:
            raise ValueError(f"{app} is not an app with pods on this node")
        if p.get("extensions"):
            raise ValueError("pods run no runtime extensions")
        revision, template, env = p["revision"], p.get("template"), p.get("env") or {}
        # A stop may come without a template: its pod's revision may be no longer kept.
        if template is None and (desired != "stopped" or pod is None):
            raise ValueError("a pod's start, or a new pod, needs its revision's template")
        shape = PodShape.load(p["shape"]) if template is not None else pod.shape
        if template is not None:
            self.pods.put_revision(revision, template)
        if pod is None:
            if sum(1 for _ in self.pods.all(app)) >= entry.pods.max:
                raise ValueError(f"{app} has its most pods ({entry.pods.max}) on this node")
            pod = Pod(app=app, key=key, revision=revision, shape=shape, env=env, updated_at=time.time())
        if desired == "stopped":
            self._stop_pod(pod)
            pod.revision, pod.env, pod.shape, pod.desired = revision, env, shape, "stopped"
            pod.observe("stopped", error=None)
            self.pods.write(pod)
            return self._pod_result(pod)
        if entry.disabled:
            raise ValueError(f"{app} is disabled in apps.yaml")
        if (pod.desired == "running" and pod.name in self.supervisor.names()
                and not changed(pod, revision, env, shape, env_once)):
            return self._pod_result(pod)
        capabilities = shim.capabilities(cfg.cluster)
        candidate = replace(pod, revision=revision, env=env, shape=shape)
        spec = launch_spec(candidate, template, cfg.cluster, env_once)
        if spec.app.native_access and env_once:
            raise ValueError("a policy-bound pod starts with its own environment only, without env_once")
        if missing := shim.required_capabilities(spec) - set(capabilities):
            raise ValueError(f"node does not run pods: it lacks {', '.join(sorted(missing))}")
        disk = self.ledger.get(pod.disk_holder)
        image = spec.disk_bytes or 0
        if disk is not None and disk.disk_bytes > image:
            raise ValueError(f"a pod's disk does not shrink: it holds {disk.disk_bytes / 2**30:g} GiB of image")
        # Its first policy-bound start: its disk is still its unbound launch's, whose
        # allocation the shim keys apart from the native driver's.
        last = self.runtimes.read(pod.name)
        moves = spec.app.native_access and disk is not None and last is not None and last.request is not None
        if moves and shim.POD_DISK_ADOPTION_CAPABILITY not in capabilities:
            raise ValueError(f"{pod.name}: its disk can't move to its policy-bound launch: "
                             f"the node lacks {shim.POD_DISK_ADOPTION_CAPABILITY}")
        # Its image as anyone may pull it, before anything changes: a pod runs only public
        # images, never one the node holds or pulls with its own registry login.
        shim.pull_public(pod.name, spec.app.image)
        # The disk first: a pod keeps it while stopped. Its run's share is claimed anew.
        self._stop_pod(pod)
        if moves:
            shim.adopt_disks(self.runtimes.read(pod.name) or last, user=spec.app.user)
        self.ledger.claim(pod.disk_holder, Need(disk_bytes=image), replace=True)
        pod.revision, pod.env, pod.shape, pod.desired = revision, env, shape, "running"
        pod.env_once_keys = sorted(env_once)
        pod.observe("starting", error=None)
        self.pods.write(pod)
        bound = self._bind(spec, command_id, shim.LAUNCH_REVISION, pod.run_holder,
                           reconcile.need(spec, overcommit=cfg.cluster.memory_overcommit))
        assert bound.execution is not None
        pod.generation = bound.execution.generation
        self.pods.write(pod)
        record = self.runtimes.read(pod.name)
        assert record is not None
        self.supervisor.watch(shim.replica(record, bound, capabilities))
        return self._pod_result(pod)

    def _pod_result(self, pod: Pod) -> dict[str, Any]:
        return {"pod": pod.key, "state": pod.state, "generation": pod.generation}

    def _stop_pod(self, pod: Pod) -> None:
        """Ends the pod's generation, if it has one running; its disk stays."""
        self._remove_replicas([pod.name])

    def _stop_pods(self, app: str) -> None:
        for pod in self.pods.all(app):
            with self.resource_lock(pod.name):
                self._stop_pod(pod)
                pod.desired = "stopped"
                pod.observe("stopped", error=None)
                self.pods.write(pod)

    def _delete_pod(self, pod: Pod) -> None:
        """Stops the pod, deletes its disk and forgets it. Its allocation's record stays,
        so a pod made again with the key goes on counting generations."""
        self._stop_pod(pod)
        record = self.runtimes.read(pod.name)
        if record is not None and self.ledger.get(pod.disk_holder) is not None:
            shim.invoke(record.binary, record.state_dir, socket.gethostname(),
                        {"operation": "delete_disks", "execution": record.execution}, daemon=record.daemon)
        self.ledger.release(pod.disk_holder)
        log_dir = Path(self.config().cluster.log_dir)
        for path in log_dir.glob(glob.escape(pod.name) + ".node.log*"):
            path.unlink(missing_ok=True)
        self.pods.delete(pod)
        self.pods.drop_unpinned()

    def _delete_pods(self, app: str) -> None:
        for pod in self.pods.all(app):
            with self.resource_lock(pod.name):
                self._delete_pod(pod)
        self.pods.remove_app(app)

    def _observe(self, pod: Pod, supervised: set[str]) -> None:
        """Records in the pod's record what the supervisor saw last."""
        health = self.supervisor.health(pod.name) if pod.name in supervised else None
        if pod.name not in supervised:
            changed_ = pod.observe("stopped", error=pod.error if pod.desired == "running" else None)
        elif health is None:
            changed_ = pod.observe("starting", error=None)
        elif health.fatal is not None:
            changed_ = pod.observe("failed", error=health.fatal, exit=health.exit)
        else:
            changed_ = pod.observe("running" if health.is_ready else "starting",
                                      error=None if health.is_ready else health.error, exit=health.exit,
                                      idle=health.is_ready and health.idle)
        if changed_:
            self.pods.write(pod)

    def app(self, p: dict[str, Any]) -> tuple[dict[str, Any], Any]:
        """An app-level change from the scheduler, for an app (`p["app"]`: the entries that
        run the app of that name, in a namespace given by id and by name), a batch (`p["batch"]`, by name), or the one entry a change of an app stopped
        (`p["entry"]`, by name, set only): `remove` it, or `set` some of its configuration.
        Settings are written to the configuration only: the scheduler drains and stops an
        app first and starts it again afterwards. `p["create"]` adds a new app's
        entry to the configuration, disabled until the app is enabled.

        A removed entry has what is left of its replicas cleaned up the way disabling does.
        Removing an app from this node alone (a scale left it no replicas here) keeps its
        data. Deleting it (`p["delete"]`) removes what this node holds of it too: its
        replicas' logs and the files of its proof jobs (`delete["files"]`) in its proof
        storage. A deleted batch's jobs (`delete["jobs"]`)
        lose their directories: record, logs and outputs. Volumes, mounts,
        storage roots and images stay, and so does whatever holds or lies in a path another
        app or batch uses, here or (by `delete["keep"]`) on another node. Returns the
        result, and what deletes the files, for after the configuration lock."""
        nothing = lambda: {}
        if "create" in p:
            entry = local_settings({}, p["create"])
            data = yaml.safe_load(self.apps_file.read_text()) or {}
            validate_entry(data, entry)
            entries = data.get("apps") or []
            if any(e.get("name") == entry["name"] for e in entries):
                raise ValueError(f"{entry['name']} is already configured on this node")
            append_entry(self.apps_file, "apps", entry)
            return {"created": [entry["name"]]}, nothing
        if "batch" in p:
            name, path = p["batch"]["name"], Path(self.batches)
            if p.get("remove"):
                removed = [name] if remove_entry(path, "batches", name) else []
                if "delete" not in p:
                    return {"removed": removed}, nothing
                return {"removed": removed}, lambda: self._delete_jobs(name, p["delete"].get("jobs") or [])
            entry = (yaml.safe_load(path.read_text()) or {}).get("batches", {}).get(name)
            if entry is None:
                return {"updated": []}, nothing
            Batch.load({**entry, **p["set"]})
            set_fields(path, "batches", name, p["set"])
            return {"updated": [name]}, nothing
        if "entry" in p:
            # The one entry a change of an app stopped: its configuration only.
            name = p["entry"]["name"]
            entries = {e["name"]: e for e in (yaml.safe_load(self.apps_file.read_text()) or {}).get("apps", [])}
            if p.get("remove") or name not in entries:
                return {"updated": []}, nothing
            changes = local_settings(entries[name], p['set'])
            candidate = {**entries[name], **changes}
            AppSpec.load(candidate)
            if changes != {'disabled': True}:
                validate_entry(yaml.safe_load(self.apps_file.read_text()), candidate)
            set_fields(self.apps_file, "apps", name, changes)
            return {"updated": [name]}, nothing
        target = p["app"]
        namespaces = {target["namespace"], target.get("namespace_name") or target["namespace"]}
        entries = {e["name"]: e for e in (yaml.safe_load(self.apps_file.read_text()) or {}).get("apps", [])}
        cfg = reconcile.load_apps(yaml.safe_load(self.apps_file.read_text()), validate_launch=False)
        apps = [a for a in cfg.apps if a.namespace in namespaces
                and a.app == target["name"]]
        if not p.get("remove"):
            changes = {}
            for app in apps:
                changes[app.name] = local_settings(entries[app.name], p['set'])
                candidate = {**entries[app.name], **changes[app.name]}
                AppSpec.load(candidate)
                if changes[app.name] != {'disabled': True}:
                    validate_entry(cfg.raw, candidate)
            for app in apps:
                set_fields(self.apps_file, "apps", app.name, changes[app.name])
            return {"updated": [a.name for a in apps]}, nothing
        removed = []
        for app in apps:
            # Its pods stop with it; their disks are data, which only a deletion removes.
            self._stop_pods(app.name)
            self._remove_replicas([f"{app.name}-{index}" for index in range(app.replicas)])
            if remove_entry(self.apps_file, "apps", app.name):
                removed.append(app)
        if "delete" not in p:
            return {"removed": [a.name for a in removed]}, nothing
        # What the node's other apps and batches use, read under the lock.
        in_use = self._paths_in_use(p["delete"].get("keep") or [], removed)
        log_dir = cfg.cluster.log_dir

        def delete() -> dict[str, Any]:
            for app in removed:
                self._delete_pods(app.name)
            return self._delete_app_files(removed, log_dir, in_use, p["delete"].get("files") or [])
        return {"removed": [a.name for a in removed]}, delete

    def _paths_in_use(self, keep: list[str], removed: list[AppSpec]) -> list[str]:
        """The host paths that a deletion keeps, with what holds or lies in one: those of
        the apps and batches this node still configures, `keep` (the ones on other nodes),
        and the volumes of the `removed` entries."""
        paths = list(keep)
        for e in (yaml.safe_load(self.apps_file.read_text()) or {}).get("apps") or []:
            paths += [e.get(k) for k in ("workdir", "proof_storage_root")]
            paths += [str(v).split(":")[0] for v in e.get("volumes") or []]
        for b in ((yaml.safe_load(Path(self.batches).read_text()) or {}).get("batches") or {}).values():
            paths += list((b or {}).get("allow") or [])
        for a in removed:
            paths += [v.split(":")[0] for v in a.volumes]
        return [os.path.realpath(p) for p in paths if isinstance(p, str) and os.path.isabs(p)]

    def _refusal(self, path: str, in_use: list[str], log_dir: str, *, inside_ok: bool = False) -> str | None:
        """Why `path` must stay, or None when it can go. Fleet's own directories stay, with
        what holds or lies in one; so do the filesystem's top level and what holds the home
        directory, and what holds a path in use or (unless `inside_ok`) lies in one."""
        if not os.path.isabs(path) or ".." in Path(path).parts:
            return "not an absolute path"
        if os.path.islink(path):
            return "a symbolic link"
        real = os.path.realpath(path)
        if len(Path(real).parts) < 3 or _holds(real, os.path.realpath(Path.home())):
            return "too close to the root of the filesystem"
        for own in (self.jobs_dir, self.apps_file.parent, Path(self.batches).parent, log_dir, Path.cwd()):
            own = os.path.realpath(own)
            if _holds(real, own) or _holds(own, real):
                return f"holds or lies in fleet's own {own}"
        for used in in_use:
            if _holds(real, used) or not inside_ok and _holds(used, real):
                return f"another app or batch uses {used}"
        return None

    def _delete(self, path: str, reason: str | None, deleted: list[str], kept: list[dict[str, str]]) -> None:
        if reason is None:
            try:
                if os.path.isdir(path) and not os.path.islink(path):
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
                deleted.append(path)
                return
            except OSError as e:
                reason = f"{type(e).__name__}: {e.strerror or e}"
        kept.append({"path": path, "reason": reason})

    def _delete_app_files(self, removed: list[AppSpec], log_dir: str, in_use: list[str], files: list[str]) -> dict[str, Any]:
        """Deletes what the `removed` entries of a deleted app held: the files of its proof
        jobs in their proof storage and their replicas' logs."""
        deleted: list[str] = []
        kept: list[dict[str, str]] = []
        roots = [os.path.realpath(a.proof_storage_root) for a in removed if a.proof_storage_root]
        for path in files if roots else []:
            if not os.path.lexists(path):
                continue
            real = os.path.realpath(path)
            if not any(real != root and _holds(root, real) for root in roots):
                kept.append({"path": path, "reason": "not in the app's proof storage on this node"})
                continue
            self._delete(path, self._refusal(path, in_use, log_dir, inside_ok=True), deleted, kept)
        logs = sorted(os.listdir(log_dir)) if os.path.isdir(log_dir) else []
        for a in removed:
            # A replica's or a pod's, with its rotated files and its follower's cursor.
            pattern = re.compile(rf"{re.escape(a.name)}(?:-\d+|@[a-z0-9][a-z0-9-]*)\.node\.log(?:\.cursor|\.\d+)?")
            for name in filter(pattern.fullmatch, logs):
                self._delete(os.path.join(log_dir, name), None, deleted, kept)
        if deleted or kept:
            log.info("deleted app's files: %d deleted, kept %s", len(deleted), kept)
        return {"deleted": deleted, "kept": kept}

    def _delete_jobs(self, batch: str, ids: list[str]) -> dict[str, Any]:
        """Deletes the directories of the jobs `ids` of deleted batch `batch`: each one's
        record, logs and outputs. One whose container may still be there stays."""
        deleted, kept = 0, []
        for ident in ids:
            try:
                job = jobs.JobDirectory(str(self.jobs_dir), ident)
            except jobs.NotFound:
                continue
            directory = Path(job.path)
            try:
                try:
                    owner = job.spec().batch
                except Exception:
                    owner = batch  # a record half written: the scheduler lists it as the batch's
                if owner != batch:
                    kept.append({"path": job.path, "reason": f"a job of batch {owner}"})
                    continue
                lease = read_json(directory / ".fleet-lease.json", {"lease": "imported"})["lease"]
                if not (directory / f".fleet-cleaned-{lease}").exists() and not self.cleanup(job):
                    kept.append({"path": job.path, "reason": "its container may still be there"})
                    continue
                shutil.rmtree(directory)
                for stop in (self.jobs_dir / ".node" / "stops").glob(f"{ident}-*.json"):
                    stop.unlink(missing_ok=True)
                deleted += 1
            except Exception as e:
                kept.append({"path": job.path, "reason": f"{type(e).__name__}: {e}"})
        if deleted or kept:
            log.info("deleted batch %s: %d job directories deleted, kept %s", batch, deleted, kept)
        return {"jobs_deleted": deleted, "kept": kept}

    # ── a restarted bridge ────────────────────────────────────────────────────

    def adopt(self) -> None:
        """Takes up what runs on this node from the records: every replica and pod
        allocation that is not cleaned, and every job attempt in flight, each with the
        resources the ledger holds for it. Claims nothing holds any more are released."""
        directories = self._job_directories()
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            done = pool.map(job_settled, [directory for directory, _ in directories])
            self.settled = {directory.name: modified for (directory, modified), yes in zip(directories, done) if yes}
        cfg = self.config()
        capabilities = shim.capabilities(cfg.cluster)
        configured = reconcile.replica_specs(cfg)
        names = set(configured)
        for path in self.runtimes.root.glob("*.json") if self.runtimes.root.is_dir() else []:
            try:
                record = shim.Allocation.read(str(path))
            except (OSError, ValueError):
                log.exception("unreadable allocation record %s", path.name)
                continue
            if record.replica is not None:
                names.add(record.replica["name"])
        for name in sorted(names):
            try:
                self._adopt_replica(name, configured.get(name), capabilities, cfg.cluster)
            except Exception:
                log.exception("adopting %s failed", name)
        for directory, _ in directories:
            if directory.name in self.settled:
                continue
            try:
                self._adopt_job(directory)
            except Exception:
                log.exception("adopting job %s failed", directory.name)
        self._release_stale_claims()

    def _adopt_replica(self, name: str, configured: AppReplicaSpec | None, capabilities: list[str],
                       cluster: ControlPlaneConfig) -> None:
        record = self.runtimes.read(name)
        if record is None or record.cleaned:
            return
        if configured is None and (bound := record.bound()) is not None and bound.pod is not None:
            # A pod has no entry in the apps file, only the node's settings around its own.
            configured = replace(bound, cluster=cluster, config={**bound.config, "shim_binary": cluster.shim_binary})
        if configured is not None and shim.outdated(record, configured):
            record = self.runtimes.follow(name, record, configured)
        spec = record.bound()
        if spec is None:
            log.warning("%s runs an allocation without a bound replica; it waits for cleanup", name)
            return
        need = reconcile.need(spec, overcommit=cluster.memory_overcommit and spec.pod is not None)
        self.ledger.adopt(Claim(holder=app_holder(name), cpus=need.cpus, gpus=list(spec.gpus),
                                memory_bytes=need.memory_bytes))
        self.supervisor.watch(shim.replica(record, spec, capabilities))

    def _adopt_job(self, directory: Path) -> None:
        if not (directory / "spec.json").is_file():
            return
        job = jobs.JobDirectory(str(self.jobs_dir), directory.name)
        status = job.status()
        if (status.state.terminal or status.launch_pending or status.state in (
                JobState.PREEMPTED, JobState.WAITING_QUOTA, JobState.WAITING_DEPENDENCY, JobState.LOST)):
            return
        spec = job.spec()
        claim = self.ledger.get(jobs.holder(job.id))
        if claim is None:
            need = jobs.need(spec)
            claim = self.ledger.adopt(Claim(holder=jobs.holder(job.id), cpus=need.cpus, gpus=list(status.gpus or [])))
        jobs.runners.start(jobs.JobRunner(spec, job.path, shim.daemon_config(self.apps_file), claim.gpus, adopt=True))

    def _release_stale_claims(self) -> None:
        supervised = self.supervisor.names()
        pods = {m.name for m in self.pods.all()}
        for claim in list(self.ledger.claims()):
            kind, _, name = claim.holder.partition(":")
            if kind in ("app", "pod"):
                stale = name not in supervised and ((record := self.runtimes.read(name)) is None or record.cleaned)
            elif kind == "job":
                stale = not jobs._going(name) and job_gone(self.jobs_dir, name)
            elif kind == "disk":
                stale = name not in pods
            else:
                stale = True
            if stale:
                log.info("releasing the stale claim of %s", claim.holder)
                self.ledger.release(claim.holder)

    def report(self) -> dict[str, Any]:
        # The results first: a command finished by then has changed the configuration read
        # below, so the scheduler never sees a create done before the node reports its entry.
        with self.lock:
            results = [{"id": p.stem, "result": v["result"], "error": v["error"]}
                for p in self.journal.glob("*.json") if (v := read_json(p)).get("done")]
        config = jobs.load_config(self.batches)
        cfg = self.config()
        apps = cfg.raw.get("apps", [])
        running = self.supervisor.names()
        with self.lock:
            starting = set(self.starting)
        pods = list(self.pods.all())
        for pod in pods:
            # A pod being changed is observed in the next report.
            lock = self.resource_lock(pod.name)
            if lock.acquire(blocking=False):
                try:
                    self._observe(pod, running)
                finally:
                    lock.release()
        runtime_instances = []
        for pod in pods:
            health = self.supervisor.health(pod.name) if pod.name in running else None
            configured = next((a for a in cfg.apps if a.name == pod.app), None)
            if health is None or health.execution is None or configured is None:
                continue
            record = self.runtimes.read(pod.name)
            if record is None or record.cleaned or record.execution != health.execution:
                continue
            if health.allocation_reserved:
                # A policy-bound pod's reservation, ready or not: the scheduler launches it.
                runtime_instances.append(RuntimeInstance(entry_name=pod.app, execution=health.execution,
                    ready=health.is_ready, services=list(configured.services) if health.is_ready else [],
                    native_observation_base64=health.native_observation_base64, gpu_ids=health.gpus).dump())
            elif health.is_ready and pod.state == "running":
                runtime_instances.append(RuntimeInstance(entry_name=pod.app, execution=health.execution,
                                                         ready=True, services=list(configured.services)).dump())
        for app in apps:
            names = [f"{app['name']}-{i}" for i in range(app.get("replicas", 1))]
            logged = names
            if app.get("pods"):
                names = []
                logged = [pod.name for pod in pods if pod.app == app["name"]]
            app.setdefault("namespace", "0" * 32)
            app.setdefault("app", app["name"])
            app.setdefault("priority", 0)
            app.setdefault("cpus", 1)
            app["gpus"] = 0 if app["kind"] == "ziren-cpu" else app.get("gpus", 1)
            app["ready"] = True
            # Started, ready or not: the scheduler starts what is not.
            app["started"] = all(name in running or name in starting for name in names)
            # Where replica and pod logs are read: one node log per replica or pod.
            app["logs"] = [os.path.join(cfg.cluster.log_dir, f"{name}.node.log") for name in logged]
            fatal: set[str] = set()
            for name in names:
                try:
                    # Its last probe: the report never waits for one.
                    health = self.supervisor.health(name) if name in running else None
                    healthy = health is not None and health.is_ready
                    if health is not None and health.fatal:
                        # The shim permanently refused this launch. Surface the reason, and record
                        # the allocation cleaned (a refused launch created nothing) so the app can
                        # be deleted and a re-enable starts a fresh generation instead of replaying.
                        app["error"] = health.fatal
                        fatal.add(name)
                        record = self.runtimes.read(name)
                        if record is not None and not record.cleaned:
                            record.cleaned = True
                            self.runtimes.write(name, record)
                    if health is not None and health.execution is not None and (healthy or health.management_ready or health.allocation_reserved):
                        record = self.runtimes.read(name)
                        if record is not None and not record.cleaned and record.execution == health.execution:
                            services = list(app.get("services", [])) if healthy else [s for s in app.get("services", []) if s == "control"]
                            if (record.driver == "openshell" or record.access_policy_sha256 is not None) and health.allocation_reserved:
                                runtime_instances.append(RuntimeInstance(entry_name=app["name"], execution=health.execution,
                                    ready=healthy, services=services if healthy else [], native_observation_base64=health.native_observation_base64,
                                    gpu_ids=health.gpus).dump())
                            elif services:
                                runtime_instances.append(RuntimeInstance(entry_name=app["name"], execution=health.execution,
                                    ready=True, services=services).dump())
                except Exception as error:
                    # One replica's record must not suppress the machine heartbeat
                    # or another command's cleanup acknowledgment.
                    log.warning("app health unavailable for %s: %s", name, type(error).__name__)
                    healthy = False
                app["ready"] &= healthy
            # A permanently-refused (fatal) replica stays alive reporting its reason but never
            # runs, and its allocation is cleaned above, so it does not keep the app from being
            # cleaned: the app is deletable, and the scheduler fails its scale with the reason.
            app["cleaned"] = not any(name in running and name not in fatal for name in names) and all((not (record := self.runtimes.read(name)) or record.cleaned) for name in names)
            if app.get("pods"):
                app["cleaned"] = not any(m.name in running for m in pods if m.app == app["name"])
        job_reports = []
        # A node keeps every job's directory, so only those that may still change are read.
        settled, self.settled = self.settled, {}
        for entry, modified in self._job_directories():
            if settled.get(entry.name) == modified:
                self.settled[entry.name] = modified
                continue
            if not (entry / "spec.json").is_file():
                continue
            try:
                job = jobs.JobDirectory(str(self.jobs_dir), entry.name)
                spec, status = job.spec(), job.status()
                lease = read_json(entry / ".fleet-lease.json", {"lease": "imported"})["lease"]
                if (entry / f".fleet-reported-{lease}").exists() and (status.state.terminal or status.state is JobState.LOST):
                    # A terminal job never runs again, and the scheduler has its last report.
                    if status.state.terminal:
                        self.settled[entry.name] = modified
                    continue
                cleaned_file = entry / f".fleet-cleaned-{lease}"
                cleaned = cleaned_file.exists()
                if not cleaned and (status.state.terminal or status.state in (JobState.PREEMPTED, JobState.LOST)):
                    cleaned = self.cleanup(job)
                    if cleaned:
                        cleaned_file.touch()
                if not status.state.terminal and status.state is not JobState.PREEMPTED and not status.launch_pending and not jobs._going(job.id):
                    status = job.update(state=JobState.LOST, error="its runner ended without recording how; cleanup must be confirmed")
                job_reports.append({"id": job.id, "lease": lease, "status": status.dump(), "spec": spec.dump(), "cleaned": cleaned,
                    "logs_ready": (entry / f".fleet-logs-{lease}").exists()})
            except (OSError, ValueError, SystemExit):
                log.exception("reading local job %s", entry.name)
        # Cleanup uses persisted executable/transport ownership, independently
        # of current launch configuration and optional feature availability.
        runtime_capabilities = sorted(set(shim.capabilities(cfg.cluster)) | {'shim-cleanup-v1'})
        for app in apps:
            if private := private_environment(app):
                app['env'] = {**app.get('env', {}), **private}
        total, free = self.ledger.capacity.totals(), self.ledger.free()
        # A GPU computing for a process Fleet didn't start is not free to place on.
        free_gpus = free.gpus - (self.ledger.foreign_gpus() if total.gpus else 0)
        now = time.time()
        full = self.reports % FULL_LISTING_EVERY == 0
        self.reports += 1
        return {"runtime_capabilities": runtime_capabilities,
            **({"runtime_instances": runtime_instances} if runtime_instances else {}),
            "version": 3, "machine": socket.gethostname(), "ready": True,
            "total_gpus": total.gpus, "total_cpus": total.cpus,
            "free_gpus": max(0, free_gpus), "free_cpus": max(0.0, free.cpus),
            "total_memory_bytes": total.memory_bytes, "free_memory_bytes": max(0, free.memory_bytes),
            "total_disk_bytes": total.disk_bytes, "free_disk_bytes": max(0, free.disk_bytes),
            "pods": self.pods.rows(pods, full=full, now=now), "pods_full": full,
            "batches": {k: v.dump() for k, v in config.batches.items()},
            "apps": apps, "jobs": job_reports, "results": results,
            **({"proof_records": records} if (records := self._proof_records(cfg)) else {})}

    def _proof_records(self, cfg: AppsConfig) -> list[dict[str, Any]]:
        """The proofs apps made themselves and reported in their entry's `reports` directory,
        oldest first and at most MAX_PROOF_RECORDS. A file that is no report is renamed
        `.bad`, so it is read once."""
        found = []
        for app in cfg.apps:
            if app.reports is None:
                continue
            root = os.path.realpath(app.reports)
            writable = [os.path.realpath(path) for path, _, options in (v.partition(":") for v in app.volumes)
                        if "{" not in path and "ro" not in options.split(",")]
            # The entry checks the path; a symbolic link must not lead the node elsewhere.
            if not any(os.path.commonpath([path, root]) == path for path in writable):
                log.warning("reports of %s are outside its writable volumes", app.name)
                continue
            try:
                with os.scandir(root) as listing:
                    for f in listing:
                        if f.name.endswith(".json") and f.is_file(follow_symlinks=False):
                            found.append((f.stat().st_mtime_ns, app.name, Path(f.path)))
            except OSError:
                pass  # not created yet, or a file deleted meanwhile
        records, files = [], {}
        for _, entry, path in sorted(found):
            if len(records) == MAX_PROOF_RECORDS:
                break
            record = proof_record(entry, path)
            if record is None:
                log.warning("%s is no proof report", path)
                path.replace(path.with_suffix(".bad"))
            elif (key := f"{entry}/{record['id']}") not in files:
                records.append(record)
                files[key] = path
        with self.lock:
            self.proof_files = files
        return records

    def proof_acknowledged(self, key: str) -> None:
        """The scheduler has the report `key` (ENTRY/ID) of the last report: its file goes."""
        with self.lock:
            path = self.proof_files.pop(key, None)
        if path is not None:
            path.unlink(missing_ok=True)

    def _job_directories(self) -> list[tuple[Path, int]]:
        """Each job directory with its modification time, which changes whenever a file
        is added to it or removed from it, and when the directory is created again."""
        found = []
        with os.scandir(self.jobs_dir) as listing:
            for entry in listing:
                try:
                    if not entry.name.startswith(".") and entry.is_dir():
                        found.append((Path(entry.path), entry.stat().st_mtime_ns))
                except OSError:
                    pass  # deleted meanwhile
        return found

    def publish(self) -> None:
        while True:
            self.finished.clear()
            try:
                report = self.report()
                print(json.dumps({"report": report}), flush=True)
            except BaseException:
                log.exception("node report unavailable")
            self.finished.wait(2)


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ["apps", "batches", "jobs-dir"]:
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    executor = NodeExecutor(args.apps, args.batches, args.jobs_dir)
    # What runs already is taken up before any command, so none starts it twice.
    executor.adopt()
    # A report without what runs would take it for gone, and its services' registrations
    # last 30 seconds at most.
    executor.supervisor.settle(FIRST_STEP_S)
    threading.Thread(target=executor.supervisor.run, args=(threading.Event(),), daemon=True).start()
    for path in executor.journal.glob("*.json"):
        entry = read_json(path)
        if not entry.get("done"):
            executor.receive(entry["command"])
    threading.Thread(target=executor.publish, daemon=True).start()
    for line in sys.stdin:
        message = json.loads(line)
        if "command" in message:
            executor.receive(message["command"])
        elif "ack" in message:
            with executor.lock:
                (executor.journal / f"{message['ack']}.json").unlink(missing_ok=True)
        elif "proof_ack" in message:
            executor.proof_acknowledged(message["proof_ack"])
        elif "reported" in message:
            (executor.jobs_dir / message["reported"] / f".fleet-reported-{message['lease']}").touch()
        elif "logs_ready" in message:
            (executor.jobs_dir / message["logs_ready"] / f".fleet-logs-{message['lease']}").touch()


if __name__ == "__main__":
    main()
