"""Admission reserves physical capacity; uncertain execution never frees quota."""
import os
import pytest

from fleet_bridge import jobs, shim
from fleet_bridge.model import Batch, ControlPlaneConfig, JobSpec, JobState, JobStatus, RuntimeIdentity

CLUSTER = ControlPlaneConfig(shim_binary="/opt/trusted-shim-runtime", shim_state_dir="/var/lib/trusted-shim")


def shim_run(job, monkeypatch, answer):
    """Gives the job a launched shim run whose shim answers each question with `answer()`."""
    shim.JobRun(job.path).book.write(shim.JobRun.NAME, shim.Allocation(executor=shim.ExecutorKind.SHIM, spec=job.id,
        binary=CLUSTER.shim_binary, state_dir=CLUSTER.shim_state_dir, execution=RuntimeIdentity(namespace="n",
            workload="p", allocation_id=job.id, lease_id="run-1", generation=1, node_id="node")))
    monkeypatch.setattr(shim, "invoke", lambda *args, **kwargs: answer())


def runner(job, spec, local):
    """The job's runner on this node, its container `local` (a fake)."""
    runner = jobs.JobRunner(spec, job.path, CLUSTER, ["0"])
    runner.local = local
    return runner


def test_one_runner_per_job_so_a_replayed_launch_starts_nothing(tmp_path):
    import threading
    from unittest.mock import Mock
    from fleet_bridge.model import JobAttempt
    job = jobs.JobDirectory(str(tmp_path), "job", must_exist=False)
    os.makedirs(job.out)
    spec = JobSpec(id="job", namespace="n", batch="p", policy=Batch(image="i"), command=["x"], gpus=1, cpus=1, out=job.out)
    spec.write(job.spec_path)
    JobStatus(id="job", state=JobState.QUEUED, submitted_at=1, gpus_requested=1, cpus=1, launch_pending=True).write(job.status_path)
    release = threading.Event()
    local = Mock(check=Mock(return_value=None), shortfall=Mock(return_value=[]), start=Mock(return_value=None))
    local.name = "trusted-shim-run"
    local.wait.side_effect = lambda: release.wait(10) and JobAttempt(exit_code=0)
    first = runner(job, spec, local)
    jobs.runners.start(first)
    jobs.runners.start(runner(job, spec, Mock()))
    assert jobs.runners.going("job") and jobs.runners.running["job"] is first
    assert not job.status().launch_pending and job.status().machine
    release.set()
    assert jobs.runners.join("job", 10) and not jobs._going("job")
    assert job.status().state is JobState.SUCCEEDED and local.start.call_count == 1


def test_cleanup_requires_positive_container_confirmation(tmp_path,monkeypatch):
    job=jobs.JobDirectory(str(tmp_path),'job',must_exist=False)
    os.makedirs(job.path)
    JobStatus(id='job',state=JobState.CANCELLED,submitted_at=1,gpus_requested=1,cpus=1,node_ip='worker',container='trusted-shim-run').write(job.status_path)
    monkeypatch.setattr(jobs,'_going',lambda _:False)
    answers=[RuntimeError('shim daemon unavailable'),{'state':'ready'},{'state':'stopped'}]
    def answer():
        value=answers.pop(0)
        if isinstance(value,Exception):
            raise value
        return value
    shim_run(job,monkeypatch,answer)
    assert not jobs.execution_stopped(job), 'a shim that does not answer can still be running the container'
    assert not jobs.execution_stopped(job)
    assert jobs.execution_stopped(job)


def test_a_cancelled_job_cannot_start_a_container_after_cleanup(tmp_path,monkeypatch):
    job=jobs.JobDirectory(str(tmp_path),'job',must_exist=False)
    os.makedirs(job.out)
    JobStatus(id='job',state=JobState.CANCELLED,submitted_at=1,gpus_requested=0,cpus=1).write(job.status_path)
    spec=JobSpec(id='job',batch='p',policy=Batch(image='python:3'),command=['true'],gpus=0,cpus=1,out=job.out)
    monkeypatch.setattr(shim,'image_present',lambda image:True)
    called=[]
    monkeypatch.setattr(shim,'invoke',lambda *args,**kwargs:called.append(args))
    rank=jobs._Rank(spec,job.path,CLUSTER,[])
    assert rank.start(1)=='job stopped before container creation'
    assert called==[]


def test_preemption_does_not_release_quota_when_container_is_unreachable(tmp_path, monkeypatch):
    job = jobs.JobDirectory(str(tmp_path), "job", must_exist=False)
    os.makedirs(job.out)
    spec = JobSpec(id="job", namespace="n", batch="p", policy=Batch(image="i"), command=["x"], gpus=1, cpus=1, out=job.out)
    spec.write(job.spec_path)
    JobStatus(id="job", state=JobState.RUNNING, submitted_at=1, started_at=1,
              gpus_requested=1, cpus=1, node_ip="unreachable").write(job.status_path)
    # Its runner does not end: it waits for a container the shim cannot be asked about.
    monkeypatch.setattr(jobs, "_going", lambda _: True)
    monkeypatch.setattr(jobs, "_end_runner", lambda _: None)
    def unreachable():
        raise RuntimeError("shim daemon unavailable")
    shim_run(job, monkeypatch, unreachable)
    result = jobs.preempt(str(tmp_path), "job", "higher priority")
    assert result.state is JobState.PREEMPTED and result.preempt_requeue
    assert not result.quota_released and "waiting for confirmed container cleanup" in result.detail
    assert not jobs.execution_stopped(job)


def test_a_runner_retries_oom_and_removes_its_container(tmp_path):
    from unittest.mock import Mock
    from fleet_bridge.model import JobAttempt, FailureCause

    job = jobs.JobDirectory(str(tmp_path), "job", must_exist=False)
    os.makedirs(job.out)
    spec = JobSpec(id="job", namespace="n", batch="p", policy=Batch(image="i"),
                   command=["x"], gpus=1, cpus=1, out=job.out, restart_on_oom=1)
    spec.write(job.spec_path)
    JobStatus(id="job", state=JobState.QUEUED, submitted_at=1, gpus_requested=1, cpus=1).write(job.status_path)
    local = Mock(name="container")
    local.name = "trusted-shim-run"
    local.check.return_value = None
    local.shortfall.return_value = []
    local.start.return_value = None
    local.wait.side_effect = [JobAttempt(exit_code=1, cause=FailureCause.GPU_OOM), JobAttempt(exit_code=0)]
    run = runner(job, spec, local)
    jobs.runners.start(run)
    assert jobs.runners.join("job", 10)
    assert job.status().state is JobState.SUCCEEDED and job.status().gpus == ["0"]
    assert [call.args for call in local.start.call_args_list] == [(1,), (2,)]
    assert len(job.status().attempts) == 2
    local.kill.assert_called_once()


def test_a_restarted_bridge_waits_for_the_attempt_in_flight_instead_of_starting_one(tmp_path):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from fleet_bridge.model import JobAttempt

    job = jobs.JobDirectory(str(tmp_path), "job", must_exist=False)
    os.makedirs(job.out)
    spec = JobSpec(id="job", namespace="n", batch="p", policy=Batch(image="i"), command=["x"], gpus=1, cpus=1, out=job.out)
    spec.write(job.spec_path)
    JobStatus(id="job", state=JobState.RUNNING, submitted_at=1, started_at=1, gpus_requested=1, cpus=1,
              attempt=1, container="trusted-shim-run", gpus=["0"]).write(job.status_path)
    local = Mock(name="container")
    local.run.record.return_value = SimpleNamespace(cleaned=False)
    local.wait.return_value = JobAttempt(exit_code=0)
    adopted = jobs.JobRunner(spec, job.path, CLUSTER, ["0"], adopt=True)
    adopted.local = local
    jobs.runners.start(adopted)
    assert jobs.runners.join("job", 10)
    status = job.status()
    assert status.state is JobState.SUCCEEDED and status.attempt == 1 and len(status.attempts) == 1
    local.start.assert_not_called()
    local.open_log.assert_called_once()
    assert local.name == "trusted-shim-run"


def test_multiple_machine_execution_is_rejected_before_the_ledger_claims_anything():
    spec = JobSpec(id="job", batch="p", policy=Batch(image="i"), command=["x"],
                   gpus=1, cpus=1, out="/tmp/job/out", nodes=2)
    with pytest.raises(ValueError, match="exactly one machine"):
        jobs.need(spec)
    # One machine: at least a CPU, and its cards.
    one = JobSpec(id="job", batch="p", policy=Batch(image="i"), command=["x"], gpus=2, cpus=0, out="/tmp/job/out")
    assert (jobs.need(one).cpus, jobs.need(one).gpus) == (1, 2)
