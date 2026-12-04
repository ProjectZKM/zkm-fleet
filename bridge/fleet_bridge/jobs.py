"""Local batch execution and container cleanup.

The Rust control plane admits jobs, resolves dependencies and owns resource policy.
This module executes commands already authorized by fleet-node: each job's container
runs to completion through the shim's Docker driver, watched by a runner thread of
the bridge. Inputs and outputs belong to the workload owner's storage; no submission
or file-upload CLI lives here.
"""

from __future__ import annotations

import fcntl
import io
import os
import re
import socket
import subprocess
import threading
import time
from dataclasses import replace
from typing import Any

import yaml

from . import shim
from .ledger import Need
from .model import (JobAttempt, GpuMemoryState, FailureCause, GpuProcess,
                    Batches, ControlPlaneConfig, JobSpec, JobState, JobStatus, merge)

GPU_OOM = re.compile(r"CUDA out of memory|OutOfMemoryError|CUBLAS_STATUS_ALLOC_FAILED|cudaErrorMemoryAllocation"
                     r"|CUDA error: out of memory", re.I)
SPEC_FILE, STATUS_FILE, OUT_DIR, METRICS_FILE = "spec.json", "status.json", "out", "metrics.jsonl"


def _sh(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, capture_output=True, text=True)


# ── the cards as they really are ─────────────────────────────────────────────

def card_memory(cards: list[str]) -> dict[str, GpuMemoryState]:
    """Physical state of host cards: free / total MiB and the processes holding memory
    (pid, MiB, command). The ledger's claim is logical; this is what is really on the card."""
    if not cards:
        return {}
    q = _sh(["nvidia-smi", "--query-gpu=index,uuid,memory.free,memory.total",
             "--format=csv,noheader,nounits", "-i", ",".join(cards)])
    out: dict[str, GpuMemoryState] = {}
    by_uuid: dict[str, str] = {}
    for line in q.stdout.strip().splitlines():
        idx, uuid_, free, total = [x.strip() for x in line.split(",")]
        out[idx] = GpuMemoryState(index=idx, free_mib=int(free), total_mib=int(total))
        by_uuid[uuid_] = idx
    apps = _sh(["nvidia-smi", "--query-compute-apps=gpu_uuid,pid,used_memory", "--format=csv,noheader,nounits"])
    for line in apps.stdout.strip().splitlines():
        uuid_, pid, used = [x.strip() for x in line.split(",")]
        if uuid_ in by_uuid:
            try:
                with open(f"/proc/{pid}/cmdline", "rb") as f:
                    cmd = f.read().replace(b"\0", b" ").decode(errors="replace").strip()[:80]
            except OSError:
                cmd = "?"
            out[by_uuid[uuid_]].holders.append(GpuProcess(pid=int(pid), mib=int(used), cmd=cmd))
    return out


def _holders(cards: list[str]) -> str:
    return "; ".join(f"card {i}: {c.held_by()}" for i, c in card_memory(cards).items())


def vram_shortfall(cards: list[str], need_mib: int | None) -> list[str]:
    """Why the granted cards cannot take the job yet ([] when they can). Without a
    stated need the job wants the whole card (95% free)."""
    short = []
    for idx, c in card_memory(cards).items():
        need = need_mib if need_mib else int(c.total_mib * 0.95)
        if c.free_mib < need:
            short.append(f"card {idx}: {c.free_mib} MiB free, needs {need} MiB; held by {c.held_by()}")
    return short


# ── records on disk ──────────────────────────────────────────────────────────

class NotFound(SystemExit):
    """No local execution record exists."""


class Conflict(SystemExit):
    """Refused because of the state it is in (the API answers 409)."""


# A job id: what a submit makes of the name, never `.`/`..` or a dot entry of the jobs dir.
JOB_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")


class JobDirectory:
    """A job's record directory and the files in it."""

    def __init__(self, jobs_dir: str, job_id: str, *, must_exist: bool = True) -> None:
        if not JOB_ID.fullmatch(job_id or ""):
            raise NotFound(f"no job {job_id!r} (not a job id)")
        self.id = job_id
        self.path = os.path.join(jobs_dir, job_id)
        if must_exist and not os.path.isdir(self.path):
            raise NotFound(f"no job {job_id}")

    @property
    def spec_path(self) -> str:
        return os.path.join(self.path, SPEC_FILE)

    @property
    def status_path(self) -> str:
        return os.path.join(self.path, STATUS_FILE)

    @property
    def out(self) -> str:
        return os.path.join(self.path, OUT_DIR)


    def spec(self) -> JobSpec:
        return JobSpec.read(self.spec_path)

    def status(self) -> JobStatus:
        return JobStatus.read(self.status_path)

    def update(self, *, force: bool = False, expected_state: JobState | None = None, **changes: Any) -> JobStatus:
        """Merges typed changes into status.json, under the job's lock (the actor, a
        cancel and a preemption write it). Once the job has ended, a late report from the
        actor that it is going (or ended otherwise) is dropped: a cancel wins. While it
        is being preempted, so is everything but a cancel and the preemption's own
        writes (force): the actor being stopped reports nothing more."""
        with open(os.path.join(self.path, ".lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            st = self.status()
            if expected_state is not None and st.state is not expected_state:
                raise Conflict(f"{self.id}: state changed during preemption")
            new_state = changes.get("state")
            if st.state.terminal and new_state not in (None, st.state):
                return st
            if st.state is JobState.PREEMPTED and not force and new_state is not JobState.CANCELLED:
                return st
            if new_state is not None and new_state.terminal:
                changes.setdefault("preempt_requeue", False)
            if new_state is not None and new_state != st.state and not new_state.terminal:
                changes.setdefault("quota_released", False)
            st = merge(st, **changes)
            st.write(self.status_path)
            return st


    def state(self) -> JobState | None:
        try:
            return self.status().state
        except (OSError, ValueError):
            return None


def holder(job_id: str) -> str:
    """The job's name in the node ledger."""
    return f"job:{job_id}"


def job_network(spec: JobSpec) -> str:
    """A namespace's or an owner's job has no network."""
    return "none" if spec.namespace or spec.owner else "host"


def job_environment(spec: JobSpec, attempt: int) -> dict[str, str]:
    """What every attempt's container gets, the job's own values over its batch's."""
    env: dict[str, str] = {"PYTHONUNBUFFERED": "1", **spec.policy.env, **spec.env,
                           "FLEET_JOB_ID": spec.id, "FLEET_OUT": spec.out,
                           "FLEET_METRICS": os.path.join(spec.out, METRICS_FILE), "FLEET_ATTEMPT": str(attempt)}
    return {k: spec.expand(v) for k, v in env.items()}


def missing_mounts(spec: JobSpec) -> list[str]:
    """Mounts that do not exist where the job landed; the job fails instead of docker
    creating them, owned by root, in someone's tree."""
    return [m.path for m in spec.mounts if not os.path.exists(m.path)]


# ── the runners ──────────────────────────────────────────────────────────────

class _Rank:
    """The cards the node ledger holds for one local batch container, which runs to
    completion through the shim: its command, environment, mounts, cards and grace."""

    def __init__(self, spec: JobSpec, job_dir: str, cluster: ControlPlaneConfig, gpus: list[str]) -> None:
        self.spec = spec
        self.gpus = gpus
        self.name = ""  # the container, as the shim names it once launched
        self.log_path = spec.log_path
        self.log: io.BufferedWriter | None = None
        self.offset = 0
        self.run, self.cluster = shim.JobRun(job_dir), cluster

    def check(self, need: int | None) -> str | None:
        """Why this machine cannot run the job at all (None when it can)."""
        missing = missing_mounts(self.spec)
        if missing:
            return f"mounts missing on {socket.gethostname()}: {missing}"
        too_big = [f"card {i}: {c.total_mib} MiB in all, the job asks {need} MiB"
                   for i, c in card_memory(self.gpus).items() if need and need > c.total_mib]
        return "--gpu-mem exceeds the card: " + "; ".join(too_big) if too_big else None

    def shortfall(self, need: int | None) -> list[str]:
        return vram_shortfall(self.gpus, need) if self.gpus else []

    def start(self, attempt: int) -> str | None:
        """Starts the container; returns why it did not start, or None."""
        # The shim never pulls. Fetch a missing image before the job's lock is taken.
        try:
            if not shim.image_present(self.spec.policy.image):
                shim.pull_image(self.spec.id, self.spec.policy.image)
        except RuntimeError as error:
            return str(error)[:500]
        with open(os.path.join(os.path.dirname(self.spec.out), ".lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            st = JobStatus.read(os.path.join(os.path.dirname(self.spec.out), STATUS_FILE))
            if st.state.terminal or st.state is JobState.PREEMPTED:
                return "job stopped before container creation"
            error = self.create(attempt)
            if error:
                return error
        self.open_log()
        return None

    def open_log(self) -> None:
        self.offset = os.path.getsize(self.log_path) if os.path.exists(self.log_path) else 0
        self.log = open(self.log_path, "ab")

    def create(self, attempt: int) -> str | None:
        """Launches the attempt's container; returns the error, or None."""
        spec, p = self.spec, self.spec.policy
        environment = job_environment(spec, attempt)
        if self.gpus:
            environment.setdefault("NVIDIA_DRIVER_CAPABILITIES", "all")
        if spec.cpus:
            environment.setdefault("OMP_NUM_THREADS", str(spec.cpus))
        try:
            status = self.run.launch(self.cluster, spec.namespace or p.namespace, spec.batch, spec.id, image=p.image,
                command=[spec.expand(a) for a in spec.command], environment=environment,
                limits={"cpu_millicores": spec.cpus * 1000 if spec.cpus else None, "memory_bytes": None},
                options={"network": job_network(spec), "gpus": self.gpus,
                    "volumes": [m.docker() for m in spec.mounts] + [f"{spec.out}:{spec.out}"], "user": p.user,
                    "workdir": spec.expand(spec.workdir) if spec.workdir else None,
                    "stop_timeout_s": p.stop_timeout_s, "shm_bytes": p.shm_gb * 2**30})
        except (RuntimeError, ValueError) as error:
            return str(error)[:500]
        self.name = str(status.get("runtime_id") or self.name)
        return None

    def wait(self) -> JobAttempt:
        """Copies the container's output to the job's log until it ends and says how it ended."""
        assert self.log is not None
        try:
            exit_status = self.run.wait(self.log)
        finally:
            self.log.close()
        code = exit_status.get("code")
        result = self.ended(code if type(code) is int else None, exit_status.get("oom_killed") is True)
        self.kill()
        return result

    def ended(self, code: int | None, host_oom: bool) -> JobAttempt:
        """How an attempt whose process exited with `code` ended: a card out of memory
        by its output, the host out of memory by the kernel's kill."""
        result = JobAttempt(exit_code=code)
        if code != 0:
            with open(self.log_path, "rb") as f:
                f.seek(self.offset)
                this_attempt = f.read()[-65536:].decode(errors="replace")
            m = GPU_OOM.search(this_attempt)
            if m:
                result = replace(result, cause=FailureCause.GPU_OOM, evidence=m.group(0), card_holders=_holders(self.gpus))
            elif host_oom:
                result = replace(result, cause=FailureCause.HOST_OOM, evidence="docker: OOMKilled")
            else:
                result = replace(result, cause=FailureCause.EXIT_CODE)
        return result

    def kill(self) -> None:
        self.run.remove(self.spec.policy.stop_timeout_s + 60)


class JobRunner:
    """Executes one finite job on this machine, including its retry budgets, in a thread
    of the bridge. The job's container runs in the shim: the runner starts each attempt,
    copies its output and decides what follows. A runner started for a job whose
    attempt is running (`adopt`: the bridge restarted) waits for that attempt first."""

    def __init__(self, spec: JobSpec, job_dir: str, cluster: ControlPlaneConfig, gpus: list[str], *,
                 adopt: bool = False) -> None:
        self.spec = spec
        self.dir = JobDirectory(os.path.dirname(job_dir), os.path.basename(job_dir))
        self.local = _Rank(spec, job_dir, cluster, gpus)
        self.gpus = gpus
        self.adopting = adopt
        self.thread = threading.Thread(target=self._run, name=f"job-{spec.id}", daemon=True)

    def start(self) -> None:
        if not self.adopting:
            self.dir.update(machine=socket.gethostname(), launch_pending=False)
        self.thread.start()

    def _wait_vram(self, need: int | None) -> bool:
        deadline = time.time() + self.spec.vram_wait_s
        while True:
            if self.dir.state() in (JobState.CANCELLED, JobState.PREEMPTED):
                return False
            short = self.local.shortfall(need)
            if not short:
                return True
            if time.time() > deadline:
                self.dir.update(state=JobState.FAILED, gpus=self.gpus, finished_at=time.time(),
                                error="cards not free in time: " + "; ".join(short))
                return False
            self.dir.update(state=JobState.WAITING_VRAM, gpus=self.gpus, detail="; ".join(short))
            time.sleep(15)

    def _attempt(self, attempt: int) -> JobAttempt:
        error = self.local.start(attempt)
        if error:
            self.local.kill()
            return JobAttempt(exit_code=None, cause=FailureCause.DOCKER_RUN, error=error)
        self.dir.update(state=JobState.RUNNING, gpus=self.gpus, container=self.local.name, attempt=attempt,
                        started_at=time.time(), detail=None)
        return self._watch()

    def _watch(self) -> JobAttempt:
        try:
            return self.local.wait()
        except Exception as error:
            self.local.kill()
            return JobAttempt(exit_code=None, cause=FailureCause.RANK_LOST, error=repr(error)[:300])

    def _adopted(self) -> JobAttempt | None:
        """How the attempt the bridge restarted during ended, waiting for it if it runs;
        None when no attempt's container is left."""
        record = self.local.run.record()
        if record is None or record.cleaned:
            return None
        self.local.name = self.dir.status().container or ""
        self.local.open_log()
        return self._watch()

    def _run(self) -> None:
        try:
            if self.dir.status().state.terminal or self.dir.state() is JobState.PREEMPTED:
                return
            need = self.spec.need_mib
            # a job queued again after a preemption goes on from its record: FLEET_ATTEMPT
            # counts on, and the budgets are what its earlier attempts left
            attempts: list[JobAttempt] = list(self.dir.status().attempts)
            attempt = len(attempts)
            adopted = self._adopted() if self.adopting else None
            if adopted is None:
                problem = self.local.check(need)
                if problem:
                    self.dir.update(state=JobState.FAILED, gpus=self.gpus, finished_at=time.time(), error=problem)
                    return
            retries, oom_restarts = budgets(self.spec, attempts)
            while True:
                if adopted is not None:
                    attempt, result, adopted = max(attempt + 1, self.dir.status().attempt or 0), adopted, None
                else:
                    attempt += 1
                    if not self._wait_vram(need):
                        return
                    result = self._attempt(attempt)
                attempts.append(result)
                code = result.exit_code
                if result.ok:
                    self.dir.update(state=JobState.SUCCEEDED, exit_code=0, attempts=attempts, finished_at=time.time())
                    return
                if self.dir.state() in (JobState.CANCELLED, JobState.PREEMPTED):
                    return  # the canceller or the preemption records how it ended
                if result.cause is not None and result.cause.oom and oom_restarts > 0:
                    oom_restarts -= 1
                elif retries > 0:
                    retries -= 1
                else:
                    self.dir.update(state=JobState.FAILED, exit_code=code, cause=result.cause, error=result.reason,
                                    attempts=attempts, finished_at=time.time())
                    return
                self.dir.update(state=JobState.RETRYING, attempts=attempts,
                                detail=f"attempt {attempt} ended {result.cause.value if result.cause else '?'} "
                                       f"(exit {code}); trying again")
        except Exception as e:  # report, never hang the cards
            self.dir.update(state=JobState.FAILED, error=repr(e), finished_at=time.time())
        finally:
            try:
                self.local.kill()
            finally:
                runners.ended(self.spec.id, self)


class Runners:
    """The job runners of this bridge, by job id."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running: dict[str, JobRunner] = {}

    def start(self, runner: JobRunner) -> None:
        """Starts `runner` unless its job has one: a replayed launch starts nothing."""
        with self.lock:
            if runner.spec.id in self.running:
                return
            self.running[runner.spec.id] = runner
        runner.start()

    def going(self, job_id: str) -> bool:
        with self.lock:
            return job_id in self.running

    def ended(self, job_id: str, runner: JobRunner) -> None:
        with self.lock:
            if self.running.get(job_id) is runner:
                del self.running[job_id]

    def join(self, job_id: str, timeout: float) -> bool:
        """Waits up to `timeout` seconds for the job's runner to end; whether it has."""
        with self.lock:
            runner = self.running.get(job_id)
        if runner is not None and runner.thread.is_alive():
            runner.thread.join(timeout)
        return not self.going(job_id)


runners = Runners()


def budgets(spec: JobSpec, attempts: list[JobAttempt]) -> tuple[int, int]:
    """--retry and --restart-on-oom left after these attempts: an out-of-memory failure
    spends a restart first, any other failure a retry; a preempted attempt spends none."""
    retries, oom_restarts = spec.retry, spec.restart_on_oom
    for a in attempts:
        if a.ok or a.cause is FailureCause.PREEMPTED:
            continue
        if a.cause is not None and a.cause.oom and oom_restarts > 0:
            oom_restarts -= 1
        else:
            retries -= 1
    return retries, oom_restarts


def need(spec: JobSpec) -> Need:
    """What the node ledger holds for a job: at least one CPU, and its GPUs."""
    if spec.nodes != 1:
        raise ValueError("batch execution requires exactly one machine")
    return Need(cpus=float(max(spec.cpus, 1)), gpus=int(spec.gpus))


# ── submit ───────────────────────────────────────────────────────────────────

def load_config(path: str) -> Batches:
    with open(path) as f:
        return Batches.load(yaml.safe_load(f) or {})


def _inside(path: str, roots: list[str]) -> bool:
    path = os.path.normpath(path)
    return any(path == r.rstrip("/") or path.startswith(r.rstrip("/") + "/") for r in roots)


# ── other actions ────────────────────────────────────────────────────────────

def _going(job_id: str) -> bool:
    """Whether a runner of this bridge watches the job."""
    return runners.going(job_id)


def execution_stopped(job: JobDirectory) -> bool:
    """A runner's end alone is not proof that the job's container stopped: the shim says."""
    return not _going(job.id) and shim.JobRun(job.path).gone()


def confirm_cleanup(job: JobDirectory) -> bool:
    st = job.status()
    if not _going(job.id) and not st.launch_pending and st.state in (JobState.CANCELLED,JobState.PREEMPTED,JobState.WAITING_QUOTA):
        shim.JobRun(job.path).remove(5)
    return execution_stopped(job)


def _state(job_id: str, st: JobStatus) -> JobState:
    """The state as it is: a job that has not ended but has no runner any more is lost
    (one being preempted has none for a moment, between its stop and its requeue)."""
    if (st.state.terminal or st.launch_pending or st.state in (JobState.PREEMPTED, JobState.WAITING_QUOTA)
            or (st.state is JobState.WAITING_DEPENDENCY and st.namespace is not None)):
        return st.state
    return JobState.LOST if not _going(job_id) else st.state


def cancel(jobs_dir: str, job_id: str) -> JobStatus:
    job = JobDirectory(jobs_dir, job_id)
    st = job.update(state=JobState.CANCELLED, finished_at=time.time())
    if st.state is not JobState.CANCELLED:
        raise Conflict(f"{job_id} already {st.state.value}: nothing to cancel")
    if st.machine or st.node_ip or st.container or st.ranks:  # location is written before container creation
        shim.JobRun(job.path).stop(job.spec().policy.stop_timeout_s)
    _end_runner(job_id)
    shim.JobRun(job.path).remove()
    return st


def _end_runner(job_id: str) -> None:
    """Waits for the job's runner to see that its job stopped; it ends with its
    container. A job queued again starts a runner of its own."""
    runners.join(job_id, 30)


# ── preemption ───────────────────────────────────────────────────────────────
#
# The control plane selects victims before starting a higher-priority workload. A job is
# stopped with grace (SIGTERM, SIGKILL its app's stop_timeout_s later), its attempt
# recorded as preempted, and it queues again for cards with the same id, out/ and
# FLEET_ATTEMPT counting on; a preemption spends no --retry. Only jobs of a
# `preemptible` app that have run its min_runtime_s are eligible (a job still waiting
# for card memory has no running work to lose). This module performs the stop,
# cleanup; the Rust scheduler chooses the plan and authorizes the next launch.

PREEMPTIBLE = (JobState.RUNNING, JobState.WAITING_VRAM, JobState.RETRYING)


def preempt(jobs_dir: str, job_id: str, reason: str) -> JobStatus:
    """Execute an admitted preemption; retain resources until cleanup is confirmed."""
    job = JobDirectory(jobs_dir, job_id)
    spec, before = job.spec(), job.status()
    if before.state not in PREEMPTIBLE or not _going(job_id):
        raise Conflict(f"{job_id} is {_state(job_id, before).value}: it holds no card to preempt")
    attempts = list(before.attempts)
    if before.state is JobState.RUNNING:
        attempts.append(JobAttempt(exit_code=None, cause=FailureCause.PREEMPTED, evidence=reason))
    st = job.update(expected_state=before.state, state=JobState.PREEMPTED, preempt_requeue=True,
                    attempts=attempts, preemptions=before.preemptions + 1, detail=f"preempted: {reason}")
    if st.state is not JobState.PREEMPTED:
        raise Conflict(f"{job_id} is {st.state.value}: nothing to preempt")
    if before.state is JobState.RUNNING:
        shim.JobRun(job.path).stop(spec.policy.stop_timeout_s)
    _end_runner(job_id)
    if not confirm_cleanup(job):
        return job.update(force=True, detail=f"preempted ({reason}): waiting for confirmed container cleanup")
    return job.status()


def requeue_job(jobs_dir: str, job_id: str) -> None:
    """Persist requeue intent; never restart while a previous container may be alive."""
    job = JobDirectory(jobs_dir, job_id)
    if job.state() not in (JobState.QUEUED, JobState.PREEMPTED):
        return
    job.update(force=True, preempt_requeue=True)
    if not confirm_cleanup(job):
        return
    job.update(force=True, state=JobState.WAITING_QUOTA, preempt_requeue=False, quota_released=job.status().quota_released, started_at=None,
               container=None, detail="preempted: waiting for resources again")
