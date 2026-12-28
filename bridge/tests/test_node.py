"""Local execution fences are independent of user authentication and admission."""
import os
import shutil
import threading
from dataclasses import replace
from unittest.mock import Mock
import pytest
import yaml

from fleet_bridge import node, reconcile, jobs, shim
from fleet_bridge.ledger import Capacity, Claim, Need, NoRoom
from fleet_bridge.model import Batch, JobSpec, JobState, JobStatus, ReplicaHealth

DOCKER = {"executor": "shim", "driver": "docker"}
GIB = 2**30
CAPACITY = Capacity(cpus=48, gpus=tuple(str(i) for i in range(8)), memory_bytes=64 * GIB, disk_bytes=100 * GIB)
CAPABILITIES = ["shim-docker-v1", "shim-prover-v1", "shim-runtime-v2", "shim-automatic-port-v1", "shim-limits-v1",
                "shim-cpu-shares-v1", shim.ISOLATION_CAPABILITY, shim.PODS_CAPABILITY, shim.BATCH_CAPABILITY]

def packaged(**entry):
    """A packaged prover's entry."""
    return {"kind": "ziren-gpu", "runtime": dict(DOCKER), "image": "ziren-gpu:1", "port_base": 0, "container_port": 8080, **entry}

class FakeReplica(shim.Replica):
    """A replica that launches nothing: ready unless told otherwise, or refused for good."""

    def __init__(self, spec, *, ready=True, fatal=None, gate=None):
        super().__init__(spec)
        self.ready, self.fatal, self.gate = ready, fatal, gate

    def launch(self):
        if self.gate is not None:
            self.gate()

    def probe(self):
        return self.health(ready=self.ready)


@pytest.fixture
def executor(tmp_path, monkeypatch):
    (tmp_path / "batches.yaml").write_text("batches: {}\n")
    (tmp_path / "apps.yaml").write_text(yaml.safe_dump({
        "shim_binary": "/opt/trusted-shim-runtime", "shim_state_dir": str(tmp_path / "shim"), "apps": [packaged(
        name="proof", namespace="a"*32, app="eth", elf_id="b"*64, disabled=True, replicas=2)]}))
    monkeypatch.setattr(shim,"capabilities",lambda _:list(CAPABILITIES))
    # The shim's answers: every cleanup confirmed. Nothing reaches a shim or Docker.
    invoked=[]
    monkeypatch.setattr(shim,"invoke",lambda binary,state,node_id,command,**kw:invoked.append(command) or {"cleaned":True,"deleted":True})
    monkeypatch.setattr(shim,"replica",lambda record,spec,capabilities:FakeReplica(spec))
    e=new_executor(tmp_path)
    e.invoked=invoked
    return e


def new_executor(tmp_path):
    """A node executor on `tmp_path`, as a restarted bridge makes it."""
    e=node.NodeExecutor(str(tmp_path/"apps.yaml"),str(tmp_path/"batches.yaml"),str(tmp_path/"jobs"),capacity=CAPACITY)
    e.ledger.busy=set
    e.pool.shutdown()
    e.pool=Mock()
    return e


def enable(executor, **fields):
    node.set_fields(executor.apps_file,"apps","proof",{"disabled":False,**fields})
    return yaml.safe_load(executor.apps_file.read_text())["apps"][0]


def specs(executor):
    return reconcile.replica_specs(executor.config())


def supervise(executor, spec, **fields):
    """Registers a fake replica of `spec` and records its first step."""
    replica=FakeReplica(spec,**fields)
    executor.supervisor.watch(replica)
    executor.supervisor._record(spec.name,replica,replica.step())
    return replica

def command(operation=1):
    return {"id":"command-1","operation":operation,"parameters":{"id":"job-1234abcd","lease":"lease-1"}}

def test_duplicate_command_is_queued_once_and_result_is_durable(executor):
    c=command();executor.receive(c);executor.receive(c)
    executor.pool.submit.assert_called_once()
    executor.launch=Mock(return_value={"id":c["parameters"]["id"]})
    executor.execute(c)
    entry=node.read_json(executor.journal/"command-1.json")
    assert entry["done"] and not entry["error"]
    executor.receive(c)
    executor.pool.submit.assert_called_once()

def test_changed_parameters_for_same_command_are_refused(executor):
    executor.receive(command());other=command();other["parameters"]["lease"]="another"
    with pytest.raises(ValueError,match="different parameters"):
        executor.receive(other)

def test_cancel_fences_launch_even_if_commands_execute_out_of_order(executor):
    executor.receive(command(2))
    with pytest.raises(ValueError,match="stopped before launch"):
        executor.launch(command()["parameters"])

def test_cancel_before_local_record_confirms_absence_without_launch(executor,monkeypatch):
    monkeypatch.setattr(jobs,"_going",lambda _:False)
    assert executor.stop(command()["parameters"],False)["cleaned"]
    monkeypatch.setattr(node,"job_gone",lambda *_:False)
    with pytest.raises(ValueError,match="without a local record"):
        executor.stop(command()["parameters"],False)

def test_stop_removes_every_replica_and_writes_nothing(executor,monkeypatch):
    cfg=yaml.safe_load(executor.apps_file.read_text())
    before=executor.apps_file.read_bytes()
    stop=Mock();monkeypatch.setattr(executor.supervisor,"stop",stop)
    monkeypatch.setattr(executor.supervisor,"names",lambda:{"proof-2","other-0"})
    result=executor.set_app({"app":cfg["apps"][0],"disabled":True})
    assert result["cleaned"]
    assert [c.args[0] for c in stop.call_args_list]==["proof-0","proof-1","proof-2"]
    assert executor.apps_file.read_bytes()==before

def test_a_stop_in_progress_holds_no_other_app_change(executor,monkeypatch):
    app=yaml.safe_load(executor.apps_file.read_text())["apps"][0]
    begun,gone=threading.Event(),threading.Event()
    def stop(name,**kwargs):
        begun.set()
        assert gone.wait(10)  # a replica's stop grace
    monkeypatch.setattr(executor.supervisor,"stop",stop)
    command={"id":"stop","operation":4,"parameters":{"app":app,"disabled":True}}
    node.write_json(executor.journal/"stop.json",{"command":command,"done":False})
    stopping=threading.Thread(target=executor.execute,args=(command,))
    stopping.start()
    try:
        assert begun.wait(10)
        assert executor.apps_lock.acquire(timeout=1),"another app's create or start takes the configuration at once"
        executor.apps_lock.release()
        assert not node.read_json(executor.journal/"stop.json")["done"],"the disable is done once its replicas are"
    finally:
        gone.set()
        stopping.join(10)
    done=node.read_json(executor.journal/"stop.json")
    assert done["error"] is None and done["result"]["cleaned"]

def test_stop_failure_does_not_confirm_cleanup(executor,monkeypatch):
    app=yaml.safe_load(executor.apps_file.read_text())["apps"][0]
    monkeypatch.setattr(executor.supervisor,"stop",Mock(side_effect=RuntimeError("shim cleanup is not confirmed")))
    with pytest.raises(RuntimeError,match="not confirmed"):
        executor.set_app({"app":app,"disabled":True})
    assert yaml.safe_load(executor.apps_file.read_text())["apps"][0]["disabled"]

def test_start_claims_and_binds_each_replica_and_supervises_it(executor):
    app=yaml.safe_load(executor.apps_file.read_text())["apps"][0]
    with pytest.raises(ValueError,match="disabled in apps.yaml"):
        executor.set_app({"app":app,"disabled":False},"start")
    enable(executor)
    assert executor.set_app({"app":app,"disabled":False},"start")["ready"]
    assert executor.supervisor.names()=={"proof-0","proof-1"}
    assert all(executor.supervisor.health(n).is_ready for n in ("proof-0","proof-1"))
    claims={c.holder:c for c in executor.ledger.claims()}
    assert sorted(claims)==["app:proof-0","app:proof-1"]
    # Each replica got its own GPU, and its bound allocation names it.
    assert sorted(g for c in claims.values() for g in c.gpus)==["0","1"]
    for name in ("proof-0","proof-1"):
        record=executor.runtimes.read(name)
        assert record.bound().gpus==claims[f"app:{name}"].gpus
        assert record.request["driver_options"]["gpus"]==claims[f"app:{name}"].gpus
        assert record.execution.lease_id=="start" and record.launch_revision==shim.LAUNCH_REVISION
    free=executor.ledger.free()
    assert (free.cpus,free.gpus)==(46,6)


def test_a_start_the_node_has_no_room_for_claims_nothing(executor):
    app=enable(executor,gpus=5)
    with pytest.raises(NoRoom,match="gpus: 3 free, needs 5"):
        executor.set_app({"app":app,"disabled":False},"start")
    assert [c.holder for c in executor.ledger.claims()]==["app:proof-0"]
    assert executor.runtimes.read("proof-1") is None and not executor.supervisor.names()


def test_a_gpu_in_use_by_another_process_is_not_handed_out(executor):
    app=enable(executor,replicas=1)
    executor.ledger.busy=lambda:{"0","2"}
    executor.set_app({"app":app,"disabled":False},"start")
    assert executor.ledger.get("app:proof-0").gpus==["1"]


def test_a_bind_that_fails_leaves_no_claim(executor,monkeypatch):
    app=enable(executor,replicas=1)
    monkeypatch.setattr(executor.runtimes,"bind",Mock(side_effect=ValueError("shim is not configured")))
    with pytest.raises(ValueError,match="not configured"):
        executor.set_app({"app":app,"disabled":False},"start")
    assert not list(executor.ledger.claims())


def test_a_disable_cleans_each_replica_then_releases_its_claim(executor):
    app=enable(executor)
    executor.set_app({"app":app,"disabled":False},"start")
    assert executor.set_app({"app":app,"disabled":True})["cleaned"]
    assert not executor.supervisor.names() and not list(executor.ledger.claims())
    assert all(executor.runtimes.read(n).cleaned for n in ("proof-0","proof-1"))
    assert [c["operation"] for c in executor.invoked]==["delete","delete"]


def test_a_claim_stays_while_its_cleanup_is_unconfirmed(executor,monkeypatch):
    app=enable(executor,replicas=1)
    executor.set_app({"app":app,"disabled":False},"start")
    monkeypatch.setattr(shim,"invoke",lambda *a,**k:{"cleaned":False})
    with pytest.raises(RuntimeError,match="not confirmed"):
        executor.set_app({"app":app,"disabled":True})
    assert executor.ledger.get("app:proof-0") is not None and not executor.runtimes.read("proof-0").cleaned

def test_pending_launch_refuses_removed_input_capture_without_starting_a_job(executor):
    c = command()
    c["parameters"]["request"] = {"code": "upload:" + "a" * 64}
    with pytest.raises(ValueError, match="app owner in storage"):
        executor.launch(c["parameters"])
    assert not (executor.jobs_dir / c["parameters"]["id"]).exists()

def batch_launch(**request):
    p = command()["parameters"]
    p.update({"owner": "owner", "namespace": "a" * 32, "tag": "scope=default",
              "batch": "training", "policy": {"image": "training:latest", "namespace": "a" * 32},
              "submitted_at": 1, "request": {"command": ["true"], "gpus": 0, "cpus": 1, **request}})
    return p


def test_storage_inputs_are_passed_to_the_app_without_capturing_code(executor, monkeypatch):
    p = batch_launch(command=["train", "--input", "s3://owner/dataset"], env=["INPUT_URI=s3://owner/dataset"])
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    executor.launch(p)
    spec = start.call_args.args[0].spec
    assert spec.command == p["request"]["command"]
    assert spec.env["INPUT_URI"] == "s3://owner/dataset"
    assert "code" not in spec.dump() and "code_dir" not in spec.dump()


def test_a_job_launch_claims_its_cpus_and_gpus_and_its_runner_gets_the_gpus(executor, monkeypatch):
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    executor.launch(batch_launch(gpus=2, cpus=0))
    claim = executor.ledger.get(jobs.holder("job-1234abcd"))
    assert (claim.cpus, claim.gpus) == (1, ["0", "1"])
    assert start.call_args.args[0].gpus == ["0", "1"]
    # A replayed launch holds the same claim.
    executor.launch(batch_launch(gpus=2, cpus=0))
    assert [c.holder for c in executor.ledger.claims()] == [jobs.holder("job-1234abcd")]


def test_a_job_the_node_has_no_room_for_goes_back_to_the_scheduler(executor, monkeypatch):
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    command = {"id": "launch", "operation": 1, "parameters": batch_launch(gpus=9)}
    node.write_json(executor.journal / "launch.json", {"command": command, "done": False})
    executor.execute(command)
    start.assert_not_called()
    assert not list(executor.ledger.claims())
    # Preempted, cleaned and marked: the scheduler queues it again under a new lease.
    status = jobs.JobDirectory(str(executor.jobs_dir), "job-1234abcd").status()
    assert status.state is JobState.PREEMPTED and "gpus" in status.error
    done = node.read_json(executor.journal / "launch.json")
    assert "no room" in done["error"] and done["result"] == {"cleaned": True, "no_room": True}


def test_a_gpu_another_process_computes_on_is_not_reported_free(executor):
    free = executor.report()["free_gpus"]
    executor.ledger.busy = lambda: {"0"}
    assert executor.report()["free_gpus"] == free - 1


def test_a_runner_that_does_not_start_releases_the_claim(executor, monkeypatch):
    monkeypatch.setattr(jobs.runners, "start", Mock(side_effect=RuntimeError("no thread")))
    with pytest.raises(RuntimeError):
        executor.launch(batch_launch())
    assert not list(executor.ledger.claims())
    assert jobs.JobDirectory(str(executor.jobs_dir), "job-1234abcd").status().state is JobState.FAILED

def test_finished_job_reports_log_completion_without_archiving_outputs(executor, monkeypatch):
    directory = executor.jobs_dir / "job-output"
    (directory / "out").mkdir(parents=True)
    (directory / "out/result.txt").write_text("app-owned output")
    JobSpec(id="job-output", batch="training", policy=Batch(image="training:latest"),
            command=["true"], gpus=0, cpus=1, out=str(directory / "out")).write(str(directory / "spec.json"))
    JobStatus(id="job-output", state=JobState.SUCCEEDED, submitted_at=1, gpus_requested=0, cpus=1).write(str(directory / "status.json"))
    node.write_json(directory / ".fleet-lease.json", {"lease": "lease-1"})
    executor.ledger.claim(jobs.holder("job-output"), Need(cpus=1))
    monkeypatch.setattr(jobs, "_going", lambda _: False)
    report = executor.report()["jobs"][0]
    assert report["cleaned"] and not report["logs_ready"]
    # Its cleanup confirmed, the job's claim is released.
    assert executor.ledger.get(jobs.holder("job-output")) is None
    assert not list(directory.glob("*.tar.gz"))
    (directory / ".fleet-logs-lease-1").touch()
    assert executor.report()["jobs"][0]["logs_ready"]

def test_a_settled_job_directory_is_read_again_only_once_it_changes(executor, monkeypatch):
    def job(ident, state):
        directory = executor.jobs_dir / ident
        (directory / "out").mkdir(parents=True)
        JobSpec(id=ident, batch="training", policy=Batch(image="training:latest"),
                command=["true"], gpus=0, cpus=1, out=str(directory / "out")).write(str(directory / "spec.json"))
        JobStatus(id=ident, state=state, submitted_at=1, gpus_requested=0, cpus=1).write(str(directory / "status.json"))
        node.write_json(directory / ".fleet-lease.json", {"lease": "lease-1"})
        (directory / ".fleet-cleaned-lease-1").touch()
        return directory
    done, lost = job("job-done", JobState.SUCCEEDED), job("job-lost", JobState.LOST)
    job("job-live", JobState.RUNNING)
    for directory in (done, lost):
        (directory / ".fleet-reported-lease-1").touch()
    monkeypatch.setattr(jobs, "_going", lambda _: True)
    read = []
    directory_of = jobs.JobDirectory
    monkeypatch.setattr(jobs, "JobDirectory", lambda root, ident, **kw: read.append(ident) or directory_of(root, ident, **kw))
    def report():
        read.clear()
        return [j["id"] for j in executor.report()["jobs"]], sorted(read)
    assert report() == (["job-live"], ["job-done", "job-live", "job-lost"])
    # A lost job may still be launched again under its lease, so it is never settled.
    assert report() == (["job-live"], ["job-live", "job-lost"])
    # A new lease, as any change in the directory, has it read again.
    node.write_json(done / ".fleet-lease.json", {"lease": "lease-2"})
    os.utime(done, ns=(1, 1))
    assert report() == (["job-done", "job-live"], ["job-done", "job-live", "job-lost"])
    # A deleted job leaves nothing behind for a later one of its name.
    shutil.rmtree(done)
    assert report() == (["job-live"], ["job-live", "job-lost"]) and "job-done" not in executor.settled
    job("job-done", JobState.RUNNING)
    assert report()[0] == ["job-done", "job-live"]

def test_a_finished_command_is_reported_without_waiting(executor):
    command = {"id": "c1", "operation": 99, "parameters": {}}
    node.write_json(executor.journal / "c1.json", {"command": command, "done": False})
    executor.execute(command)
    assert executor.finished.is_set()
    assert node.read_json(executor.journal / "c1.json")["error"] == "unsupported node operation"

def test_healthy_proof_app_is_ready_and_enable_preserves_actors(executor, monkeypatch):
    app=enable(executor)
    for spec in specs(executor).values():
        supervise(executor,spec)
    start,stop=Mock(),Mock()
    monkeypatch.setattr(executor.supervisor,'start',start);monkeypatch.setattr(executor.supervisor,'stop',stop)
    assert executor.report()['apps'][0]['ready'] is True
    assert executor.set_app({'app':app,'disabled':False},'again')['ready']
    start.assert_not_called();stop.assert_not_called()
    assert not list(executor.ledger.claims())
    assert not ReplicaHealth(name='gpu',spec='hash',ready=False).is_ready
    assert not ReplicaHealth(name='gpu',ready=True).is_ready
    assert ReplicaHealth(name='gpu',spec='hash',ready=True).is_ready

def test_a_start_in_progress_holds_neither_other_app_changes_nor_the_report(executor, monkeypatch):
    app=enable(executor)
    names=list(specs(executor))
    begun,ready=threading.Event(),threading.Event()
    def gate():
        begun.set()
        assert ready.wait(10)
    monkeypatch.setattr(shim,'replica',lambda record,spec,capabilities:FakeReplica(spec,gate=gate))
    command={'id':'start','operation':4,'parameters':{'app':app,'disabled':False}}
    node.write_json(executor.journal/'start.json',{'command':command,'done':False})
    starting=threading.Thread(target=executor.execute,args=(command,))
    starting.start()
    try:
        assert begun.wait(10)
        # Another app's change takes the configuration at once.
        assert executor.apps_lock.acquire(timeout=1)
        executor.apps_lock.release()
        app=executor.report()['apps'][0]
        assert (app['ready'],app['started'])==(False,True),'being started counts as started: the scheduler sends no second start'
    finally:
        ready.set()
        starting.join(10)
    assert node.read_json(executor.journal/'start.json')['error'] is None
    assert sorted(executor.supervisor.names())==names and not executor.starting
    app=executor.report()['apps'][0]
    assert (app['ready'],app['started'])==(True,True)

def test_report_surfaces_a_fatal_launch_and_cleans_its_allocation(executor):
    enable(executor)
    # Bind an allocation as a launch would, then have its replica report a permanent refusal.
    bound = executor.runtimes.bind(specs(executor)["proof-0"], "cmd")
    supervise(executor, bound, fatal="invalid runtime or trust contract")
    app = executor.report()["apps"][0]
    # The reason is surfaced, the replica is not ready, and its allocation is recorded cleaned.
    assert app["error"] == "invalid runtime or trust contract"
    assert app["ready"] is False
    assert executor.runtimes.read("proof-0").cleaned
    # A fatal replica, alive but never running, does not keep the app from being cleaned (deletable).
    assert app["cleaned"] is True

def test_a_changed_prover_retains_its_actor_until_explicit_cleanup(executor, monkeypatch):
    enable(executor)
    supervise(executor, specs(executor)['proof-0'])
    app = enable(executor, image='packaged:2')
    start, stop = Mock(), Mock()
    monkeypatch.setattr(executor.supervisor, 'start', start)
    monkeypatch.setattr(executor.supervisor, 'stop', stop)
    with pytest.raises(ValueError, match='retained until explicit cleanup'):
        executor.set_app({'app':app, 'disabled':False}, 'upgrade')
    start.assert_not_called()
    stop.assert_not_called()

def test_a_replica_not_yet_probed_keeps_machine_heartbeat_and_command_results(executor):
    enable(executor)
    proof0, proof1 = specs(executor).values()
    # proof-0 is registered but not stepped yet; the report never waits for a probe.
    executor.supervisor.watch(FakeReplica(proof0))
    supervise(executor, proof1)
    node.write_json(executor.journal / 'cleanup.json', {'command': {'id': 'cleanup'},
                                                     'done': True, 'result': {'cleaned': True}, 'error': None})
    report = executor.report()
    assert report['ready'] and report['total_gpus'] == 8
    assert not report['apps'][0]['ready'] and report['apps'][0]['started']
    assert report['results'][0]['result']['cleaned']


def test_a_report_carries_the_ledgers_totals_and_what_is_free(executor):
    app = enable(executor, replicas=1, gpus=2, cpus=8, memory_gb=4)
    executor.set_app({'app': app, 'disabled': False}, 'start')
    executor.ledger.claim('disk:agents@m1', Need(disk_bytes=10 * GIB))
    report = executor.report()
    assert (report['total_cpus'], report['free_cpus'], report['total_gpus'], report['free_gpus']) == (48, 40, 8, 6)
    assert (report['total_memory_bytes'], report['free_memory_bytes']) == (64 * GIB, 60 * GIB)
    assert (report['total_disk_bytes'], report['free_disk_bytes']) == (100 * GIB, 90 * GIB)


def test_an_overbooked_ledger_reports_nothing_free_rather_than_less(executor):
    executor.ledger.adopt(Claim(holder='app:x-0', cpus=60, memory_bytes=80 * GIB))
    report = executor.report()
    assert (report['free_cpus'], report['free_memory_bytes']) == (0, 0)

def test_start_takes_resources_from_apps_yaml_and_stops_extra_replicas(executor,monkeypatch):
    app=yaml.safe_load(executor.apps_file.read_text())["apps"][0]
    enable(executor,gpus=2,cpus=8,replicas=1)
    extra=replace(specs(executor)["proof-0"],name="proof-1",index=1)
    supervise(executor,extra)
    executor.ledger.claim("app:proof-1",Need(cpus=8,gpus=2))
    assert executor.set_app({"app":app,"disabled":False,"scale_id":"resize"},"resize")["ready"]
    assert executor.supervisor.names()=={"proof-0"}
    assert executor.ledger.get("app:proof-1") is None
    claim=executor.ledger.get("app:proof-0")
    assert (claim.cpus,len(claim.gpus))==(8,2)
    replica=executor.runtimes.read("proof-0").bound()
    assert (replica.name,replica.app.gpus,replica.app.cpus)==("proof-0",2,8)

@pytest.mark.parametrize("field,value",[("namespace","another"),("app","other-app"),("elf_id","c"*64),("tag","other"),("kind","app")])

def test_scale_cannot_change_machine_app_scope(executor,field,value):
    before=executor.apps_file.read_bytes()
    app=yaml.safe_load(before)["apps"][0];app[field]=value
    with pytest.raises(ValueError,match="scope"):
        executor.set_app({"app":app,"disabled":True})
    assert executor.apps_file.read_bytes()==before

def test_resource_update_preserves_comments_and_handles_flow_yaml(tmp_path):
    for text in ["# machine config\napps:\n- name: app # owner label\n  kind: app\n  image: image:latest\n",
                 "# machine config\napps: [{name: app, kind: app, image: 'image:latest'}]\n"]:
        p=tmp_path/"apps.yaml";p.write_text(text)
        node.set_fields(p,"apps","app",{"disabled":True,"gpus":2,"cpus":8,"replicas":3})
        data=yaml.safe_load(p.read_text())["apps"][0]
        assert (data["gpus"],data["cpus"],data["replicas"],data["disabled"])==(2,8,3,True)
        assert data["image"]=="image:latest" and "# machine config" in p.read_text()

@pytest.mark.parametrize("lists",["- ","  - "])

def test_settings_update_replaces_block_lists_and_maps_however_indented(tmp_path,lists):
    p=tmp_path/"apps.yaml"
    p.write_text(f"apps:\n- name: app\n  kind: app\n  volumes:   # mounts\n  {lists}/old/a\n  {lists}/old/b:ro\n"
                 f"  env:\n    HOME: /home/old\n  command:\n  {lists}python\n  {lists}main.py\n  image: image:latest\n"
                 "- name: other\n  kind: app\n  volumes:\n  - /keep\n")
    for fields in [{"volumes":["/new/a"]},{"command":["/new/python","main.py"]},{"env":{"HOME":"/home/new"}},
                   {"volumes":["/new/b"],"command":["/new/b/python"],"workdir":"/new/b"}]:
        node.set_fields(p,"apps","app",fields)
        apps=yaml.safe_load(p.read_text())["apps"]
        assert {k:apps[0][k] for k in fields}==fields and apps[0]["image"]=="image:latest"
        assert apps[1]=={"name":"other","kind":"app","volumes":["/keep"]}
    assert "# mounts" in p.read_text()

def test_settings_update_never_writes_a_file_that_does_not_read_back(tmp_path,monkeypatch):
    p=tmp_path/"apps.yaml";p.write_text("apps:\n- name: app\n  kind: app\n  volumes:\n  - /old\n")
    before=p.read_bytes()
    monkeypatch.setattr(node.json,"dumps",lambda value:"[unclosed")
    with pytest.raises(ValueError,match="would break"):
        node.set_fields(p,"apps","app",{"volumes":["/new"]})
    assert p.read_bytes()==before and not list(tmp_path.glob("*.node-tmp"))

APPS = """# machine config
cluster: {log_dir: /tmp}
apps:
# the GOAT worker
- name: goat
  kind: ziren-gpu
  env:
    X: "1"

# ethproofs: retired
- name: eth
  kind: ziren-gpu   # owner label
- {name: flow, kind: app}
# trailing note
"""

def test_remove_entry_keeps_every_other_line(tmp_path):
    p=tmp_path/"apps.yaml";p.write_text(APPS)
    assert node.remove_entry(p,"apps","eth")
    text=p.read_text()
    assert [s["name"] for s in yaml.safe_load(text)["apps"]]==["goat","flow"]
    assert "ethproofs: retired" not in text and "owner label" not in text
    assert "# machine config" in text and "# the GOAT worker" in text and "# trailing note" in text
    assert len(list(tmp_path.glob("apps.yaml.removed-*")))==1
    assert node.remove_entry(p,"apps","flow")
    assert node.remove_entry(p,"apps","goat")
    assert yaml.safe_load(p.read_text())["apps"]==[]
    assert "# trailing note" in p.read_text()
    assert not node.remove_entry(p,"apps","goat")

def test_remove_entry_keeps_the_newest_backups(tmp_path):
    p=tmp_path/"apps.yaml";p.write_text(APPS)
    old=[tmp_path/f"apps.yaml.removed-2026010{i}T000000Z" for i in range(1,8)]
    for f in old+[tmp_path/"apps.yaml.removed-by-hand", tmp_path/"batches.yaml.removed-20260101T000000Z"]:
        f.write_text("old")
    assert node.remove_entry(p,"apps","eth")
    kept=sorted(f.name for f in tmp_path.glob("apps.yaml.removed-2*"))
    assert len(kept)==node.REMOVAL_BACKUPS and kept[-1]>old[-1].name, kept
    assert (tmp_path/"apps.yaml.removed-by-hand").exists(), "a file Fleet did not write stays"
    assert (tmp_path/"batches.yaml.removed-20260101T000000Z").exists(), "another file's backups stay"

def test_remove_entry_drops_one_batch(tmp_path):
    p=tmp_path/"batches.yaml"
    p.write_text("batches:\n  trainer:\n    image: a\n  # retired\n  old:\n    image: b\n    allow: [/srv]\n  last: {image: c}\n")
    assert node.remove_entry(p,"batches","old")
    assert sorted(yaml.safe_load(p.read_text())["batches"])==["last","trainer"] and "retired" not in p.read_text()
    assert node.remove_entry(p,"batches","last") and node.remove_entry(p,"batches","trainer")
    assert yaml.safe_load(p.read_text())["batches"]=={}

def test_remove_entry_leaves_flow_sections_and_unknown_names_alone(tmp_path):
    p=tmp_path/"apps.yaml";text="apps: [{name: a, kind: app}]\n";p.write_text(text)
    assert not node.remove_entry(p,"apps","a") and p.read_text()==text
    assert not node.remove_entry(p,"batches","a")

def app_message(executor, ident, change, app=None, batch=None, ns="a"*32, ns_name=""):
    target = {"batch": {"name": batch}} if batch else {"app": {"namespace": ns, "namespace_name": ns_name, "name": app}}
    executor.execute({"id": ident, "operation": 7, "parameters": {**target, **change}})
    done = node.read_json(executor.journal/f"{ident}.json")
    return done["result"], done["error"]

def test_app_removal_cleans_up_and_drops_the_entry(executor,monkeypatch):
    stop=Mock();monkeypatch.setattr(executor.supervisor,"stop",stop)
    apps=yaml.safe_load(executor.apps_file.read_text())
    apps["apps"]+=[packaged(name="other-ns",namespace="zkm",app="eth",elf_id="b"*64),
                           {"name":"web","kind":"app","runtime":dict(DOCKER),"namespace":"zkm"}]
    executor.apps_file.write_text(yaml.safe_dump(apps))
    assert app_message(executor,"remove-1",{"remove":True},app="eth")==({"removed":["proof"]},None)
    assert [c.args[0] for c in stop.call_args_list]==["proof-0","proof-1"]
    assert app_message(executor,"remove-2",{"remove":True,"delete":{}},app="eth")==({"removed":[],"deleted":[],"kept":[]},None)
    assert app_message(executor,"remove-3",{"remove":True},app="web",ns="1"*32,ns_name="zkm")==({"removed":["web"]},None)
    assert [s["name"] for s in yaml.safe_load(executor.apps_file.read_text())["apps"]]==["other-ns"]
    (executor.apps_file.parent/"batches.yaml").write_text("batches:\n  old: {image: a}\n  kept: {image: b}\n")
    assert app_message(executor,"remove-4",{"remove":True},batch="old")==({"removed":["old"]},None)
    assert list(yaml.safe_load((executor.apps_file.parent/"batches.yaml").read_text())["batches"])==["kept"]

def removable(executor, monkeypatch):
    """Replicas that stop at once and leave no container."""
    monkeypatch.setattr(executor.supervisor,"stop",Mock())

def files(root, *paths):
    for path in paths:
        (root/path).parent.mkdir(parents=True,exist_ok=True);(root/path).write_text("x")

def configure(executor, *entries, log_dir=None):
    apps=yaml.safe_load(executor.apps_file.read_text())
    apps["apps"]=list(entries)
    if log_dir:
        apps["log_dir"]=str(log_dir)
    executor.apps_file.write_text(yaml.safe_dump(apps))

def prover(name, app, data, **more):
    """A prover's entry, which keeps proofs in data/<app>/store."""
    return packaged(name=name,namespace="a"*32,app=app,elf_id="b"*64,
        proof_storage_root=str(data/app/"store"),**more)

def test_removing_an_app_from_one_node_keeps_its_data(executor,monkeypatch,tmp_path_factory):
    """A scale that leaves a node no replicas has it remove the app's entries; the app runs on elsewhere."""
    removable(executor,monkeypatch)
    data=tmp_path_factory.mktemp("data")
    files(data,"eth/store/outputs/job-1/lease/proof.json","logs/eth-worker-0.node.log")
    configure(executor,prover("eth-worker","eth",data),log_dir=data/"logs")
    assert app_message(executor,"remove-1",{"remove":True},app="eth")==({"removed":["eth-worker"]},None)
    assert len([f for f in data.rglob("*") if f.is_file()])==2

def test_deleting_an_app_deletes_what_its_entries_held(executor,monkeypatch,tmp_path_factory):
    """A deleted app's node deletes its replicas' logs and the files of its proof jobs in its proof
    storage. Its storage root and volumes stay, and so does what isn't its own."""
    removable(executor,monkeypatch)
    data=tmp_path_factory.mktemp("data")
    files(data,"eth/store/outputs/job-1/lease/proof.json","eth/store/outputs/job-2/lease/proof.json",
          "eth/store/inputs/i1","eth/store/elf/e1","models/weights","elsewhere/proof.json",
          "logs/eth-worker-0.node.log","logs/eth-worker-0.node.log.cursor","logs/eth-worker-11.node.log",
          "logs/eth-worker-db-0.node.log","logs/eth-worker-db-0.node.log.cursor","logs/node.log")
    configure(executor,prover("eth-worker","eth",data,volumes=[f"{data/'models'}:ro"]),
              log_dir=data/"logs")
    listed=[str(data/p) for p in ("eth/store/outputs/job-1","eth/store/inputs/i1","eth/store/elf/e1","eth/store/inputs/gone",
                                    "eth/store","elsewhere/proof.json")]
    result,error=app_message(executor,"remove-1",{"remove":True,"delete":{"keep":[],"files":listed}},app="eth")
    assert error is None and result["removed"]==["eth-worker"]
    assert sorted(result["deleted"])==sorted(str(data/p) for p in ("eth/store/outputs/job-1","eth/store/inputs/i1","eth/store/elf/e1",
        "logs/eth-worker-0.node.log","logs/eth-worker-0.node.log.cursor","logs/eth-worker-11.node.log"))
    assert result["kept"]==[{"path":str(data/p),"reason":"not in the app's proof storage on this node"} for p in ("eth/store","elsewhere/proof.json")]
    left=sorted(str(f.relative_to(data)) for f in data.rglob("*") if f.is_file())
    assert left==["elsewhere/proof.json","eth/store/outputs/job-2/lease/proof.json","logs/eth-worker-db-0.node.log",
                  "logs/eth-worker-db-0.node.log.cursor","logs/node.log",
                  "models/weights"]

def test_deleting_an_app_keeps_what_another_app_or_batch_uses(executor,monkeypatch,tmp_path_factory):
    """A proof job's files stay when they hold a path that another app or batch uses: on this node, as
    its configuration says, or on another, as the scheduler says. So does what is too close to the root
    or holds fleet's own files."""
    removable(executor,monkeypatch)
    data=tmp_path_factory.mktemp("data")
    files(data,"web/store/outputs/job-1/shared/state")
    job,shared=str(data/"web/store/outputs/job-1"),str(data/"web/store/outputs/job-1/shared")
    cases=[
        ({}, [prover("web-db","db",data,volumes=[shared])], "batches: {}\n"),
        ({"keep":[shared]}, [], "batches: {}\n"),
        ({}, [], f"batches:\n  render: {{image: a, allow: [{shared}]}}\n"),
    ]
    for n,(change,others,batches) in enumerate(cases):
        configure(executor,prover("web-gpu","web",data),*others)
        (executor.apps_file.parent/"batches.yaml").write_text(batches)
        result,error=app_message(executor,f"remove-{n}",{"remove":True,"delete":{**change,"files":[job]}},app="web")
        assert error is None and result["kept"]==[{"path":job,"reason":f"another app or batch uses {shared}"}], result
        assert (data/"web/store/outputs/job-1/shared/state").exists()
    (executor.apps_file.parent/"batches.yaml").write_text("batches: {}\n")
    executor.jobs_dir.mkdir(exist_ok=True)
    own=str(executor.jobs_dir.parent)
    for n,(root,path,reason) in enumerate([("/","/opt","too close to the root of the filesystem"),
                                           (os.path.dirname(own),own,f"holds or lies in fleet's own {executor.jobs_dir}")]):
        configure(executor,{**prover("web-gpu","web",data),"proof_storage_root":root})
        result,error=app_message(executor,f"root-{n}",{"remove":True,"delete":{"files":[path]}},app="web")
        assert result["kept"]==[{"path":path,"reason":reason}], result
    assert os.path.isdir("/opt") and executor.apps_file.exists()

def job_directory(executor, ident, batch, *, cleaned=True):
    directory=executor.jobs_dir/ident
    (directory/"out").mkdir(parents=True)
    (directory/"out/frame.png").write_text("output")
    JobSpec(id=ident, batch=batch, policy=Batch(image="render:1"), command=["true"], gpus=0, cpus=1,
            out=str(directory/"out")).write(str(directory/"spec.json"))
    node.write_json(directory/".fleet-lease.json", {"lease": "lease-1"})
    if cleaned:
        (directory/".fleet-cleaned-lease-1").touch()
    stops=executor.jobs_dir/".node"/"stops";stops.mkdir(parents=True,exist_ok=True)
    node.write_json(stops/f"{ident}-lease-1.json", {"operation": 2})
    return directory

def test_deleting_a_batch_deletes_its_jobs_directories(executor,monkeypatch):
    """Each listed job of the deleted batch loses its directory: record, logs and outputs. One of another
    batch stays, and so does one whose container may still be there."""
    (executor.apps_file.parent/"batches.yaml").write_text("batches:\n  render: {image: a}\n")
    done=job_directory(executor,"job-done","render")
    unsure=job_directory(executor,"job-unsure","render",cleaned=False)
    other=job_directory(executor,"job-other","train")
    monkeypatch.setattr(jobs,"_going",lambda _:False);monkeypatch.setattr(node,"job_gone",lambda *_:False)
    result,error=app_message(executor,"remove-1",{"remove":True,"delete":{"jobs":["job-done","job-unsure","job-other","job-gone","../etc"]}},batch="render")
    assert error is None
    assert result=={"removed":["render"],"jobs_deleted":1,"kept":[
        {"path":str(unsure),"reason":"its container may still be there"},{"path":str(other),"reason":"a job of batch train"}]}
    assert not done.exists() and unsure.exists() and other.exists()
    assert sorted(p.name for p in (executor.jobs_dir/".node"/"stops").iterdir())==["job-other-lease-1.json","job-unsure-lease-1.json"]

def test_an_app_whose_cleanup_is_uncertain_stays_configured(executor,monkeypatch):
    monkeypatch.setattr(executor.supervisor,"stop",Mock(side_effect=RuntimeError("shim cleanup is not confirmed")))
    result,error=app_message(executor,"remove-1",{"remove":True},app="eth")
    assert "not confirmed" in error
    assert [s["name"] for s in yaml.safe_load(executor.apps_file.read_text())["apps"]]==["proof"]

SETTINGS = """# machine config
shim_binary: /opt/trusted-shim-runtime
shim_state_dir: /var/lib/trusted-shim
apps:
# the web app
- name: web # owner label
  kind: app
  runtime: {executor: shim, driver: docker}
  namespace: zkm
  image: web:1
  env:
    A: "1"
    B: "2"
  replicas: 1
- {name: other, kind: app, runtime: {executor: shim, driver: docker}, namespace: zkm, image: other:1}
"""

def test_app_settings_are_written_without_touching_other_lines(executor):
    executor.apps_file.write_text(SETTINGS)
    change={"set":{"image":"web:2","env":{"A":"3"},"shm_gb":8}}
    assert app_message(executor,"set-1",change,app="web",ns="1"*32,ns_name="zkm")==({"updated":["web"]},None)
    text=executor.apps_file.read_text()
    web,other=yaml.safe_load(text)["apps"]
    assert (web["image"],web["env"],web["shm_gb"],web["replicas"])==("web:2",{"A":"3"},8,1)
    assert other=={"name":"other","kind":"app","runtime":DOCKER,"namespace":"zkm","image":"other:1"}
    assert "# machine config" in text and "# the web app" in text and "owner label" in text
    assert app_message(executor,"set-2",{"set":{"image":"x:1"}},app="missing",ns="zkm")==({"updated":[]},None)

def test_invalid_app_settings_leave_the_configuration_alone(executor):
    executor.apps_file.write_text(SETTINGS)
    result,error=app_message(executor,"set-1",{"set":{"replicas":"many"}},app="web",ns="zkm")
    assert error and executor.apps_file.read_text()==SETTINGS

def test_batch_settings_are_written_and_validated(executor):
    path=executor.apps_file.parent/"batches.yaml"
    path.write_text("batches:\n  # trainer\n  train:\n    image: t:1\n    allow: [/srv]\n  other: {image: o:1}\n")
    assert app_message(executor,"set-1",{"set":{"image":"t:2","allow":["/srv","/data"]}},batch="train")==({"updated":["train"]},None)
    batches=yaml.safe_load(path.read_text())["batches"]
    assert batches["train"]=={"image":"t:2","allow":["/srv","/data"]} and batches["other"]=={"image":"o:1"}
    assert "# trainer" in path.read_text()
    before=path.read_text()
    result,error=app_message(executor,"set-2",{"set":{"priority":"high"}},batch="train")
    assert error and path.read_text()==before
    assert app_message(executor,"set-3",{"set":{"image":"x"}},batch="missing")==({"updated":[]},None)

def test_a_stopped_entry_gets_its_configuration_by_name(executor):
    executor.apps_file.write_text(SETTINGS)
    executor.execute({"id":"set-1","operation":7,"parameters":{"entry":{"name":"web"},"set":{"disabled":True,"replicas":2,"image":"web:3"}}})
    done=node.read_json(executor.journal/"set-1.json")
    assert (done["result"],done["error"])==({"updated":["web"]},None)
    web=yaml.safe_load(executor.apps_file.read_text())["apps"][0]
    assert (web["disabled"],web["replicas"],web["image"])==(True,2,"web:3")
    executor.execute({"id":"set-2","operation":7,"parameters":{"entry":{"name":"missing"},"set":{"disabled":True}}})
    assert node.read_json(executor.journal/"set-2.json")["result"]=={"updated":[]}

@pytest.mark.parametrize("mount", ["/run", "/var/run", "/dev", "/proc", "/sys", "/var/lib/docker", "/var/lib/containerd"])

def test_batch_launch_refuses_runtime_mounts_even_when_policy_allows_them(executor, monkeypatch, mount):
    p = command()["parameters"]
    p.update({"owner": "owner", "namespace": "a" * 32, "batch": "training", "submitted_at": 1,
              "policy": {"image": "test", "namespace": "a" * 32, "allow": [mount]},
              "request": {"command": ["true"], "gpus": 0, "cpus": 1, "mount": [mount]}})
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    with pytest.raises(ValueError, match="mount outside allowed roots"):
        executor.launch(p)
    start.assert_not_called()

def test_batch_launch_refuses_a_socket_under_an_allowed_storage_root(executor, monkeypatch, tmp_path_factory):
    import socket
    storage = tmp_path_factory.mktemp("batch-storage")
    path = storage / "daemon.sock"
    p = command()["parameters"]
    p.update({"owner": "owner", "namespace": "a" * 32, "batch": "training", "submitted_at": 1,
              "policy": {"image": "test", "namespace": "a" * 32, "allow": [str(storage)]},
              "request": {"command": ["true"], "gpus": 0, "cpus": 1, "mount": [str(path)]}})
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(path))
        with pytest.raises(ValueError, match="regular files or directories"):
            executor.launch(p)
    start.assert_not_called()

@pytest.mark.parametrize("kind", ["file", "directory"])

def test_batch_launch_keeps_approved_regular_storage_usable(executor, monkeypatch, tmp_path_factory, kind):
    storage = tmp_path_factory.mktemp("approved-storage")
    path = storage / "input"
    if kind == "file":
        path.write_text("input data")
    else:
        path.mkdir()
    p = command()["parameters"]
    p.update({"owner": "owner", "namespace": "a" * 32, "batch": "training", "submitted_at": 1,
              "policy": {"image": "test", "namespace": "a" * 32, "allow": [str(storage)]},
              "request": {"command": ["true"], "gpus": 0, "cpus": 1, "mount": [str(path) + ":ro"]}})
    start = Mock()
    monkeypatch.setattr(jobs.runners, "start", start)
    executor.launch(p)
    assert start.call_args.args[0].spec.mounts[0].path == str(path)

@pytest.mark.parametrize("text", [
    APPS,
    "# machine config\napps:\n- name: only\n  kind: app\n  image: a:1\n# trailing note\n",
    "# machine config\napps: []\n",
])

def test_append_entry_keeps_every_other_line(tmp_path, text):
    p=tmp_path/"apps.yaml";p.write_text(text)
    node.append_entry(p,"apps",{"name":"new","kind":"app","namespace":"zkm","disabled":True,"image":"web:1"})
    apps=yaml.safe_load(p.read_text())["apps"]
    assert apps[-1]=={"name":"new","kind":"app","namespace":"zkm","disabled":True,"image":"web:1"}
    assert [s["name"] for s in apps[:-1]]==[s["name"] for s in yaml.safe_load(text)["apps"] or []]
    for line in text.splitlines():
        if line.startswith("#"):
            assert line in p.read_text()

@pytest.mark.parametrize("text", [
    'log_dir: /logs\napps:\n- name: web\n  kind: app\nscheduler_admin: https://fleet:8905\n',
    'apps:\n- {"name": "web", "kind": "app"}\nscheduler_admin: https://fleet:8905\n',
    'apps:\n  - {"name": "web", "kind": "app"}  # placed by the scheduler\n# admin\nscheduler_admin: https://fleet:8905\n',
    'scheduler_admin: https://fleet:8905\napps:\n- {"name": "web", "kind": "app"}',
])

def test_appended_entries_stay_in_the_list_before_the_keys_after_it(tmp_path, text):
    p=tmp_path/"apps.yaml";p.write_text(text)
    for name in ("first","second"):
        node.append_entry(p,"apps",{"name":name,"kind":"app","namespace":"zkm","disabled":True,"image":"web:1"})
    config=yaml.safe_load(p.read_text())
    assert [a["name"] for a in config["apps"]]==["web","first","second"]
    assert config["scheduler_admin"]=="https://fleet:8905"
    assert {k:v for k,v in config.items() if k!="apps"}=={k:v for k,v in yaml.safe_load(text).items() if k!="apps"}
    for line in text.splitlines():
        assert line in p.read_text()

def test_create_adds_a_disabled_app_and_refuses_a_taken_name(executor):
    entry={"name":"web","kind":"app","runtime":DOCKER,"namespace":"a"*32,"disabled":True,"image":"web:1","port_base":50100,"gpus":1}
    assert app_message(executor,"create-1",{"create":entry},app="web",ns="a"*32)==({"created":["web"]},None)
    assert yaml.safe_load(executor.apps_file.read_text())["apps"][-1]==entry
    result,error=app_message(executor,"create-2",{"create":entry},app="web",ns="a"*32)
    assert error and "already configured" in str(error)

def test_a_report_carries_a_create_done_only_with_its_entry(executor,monkeypatch):
    """A create that finishes while a report is read is reported with its entry, in the next one."""
    entry={"name":"web","kind":"app","runtime":DOCKER,"namespace":"a"*32,"disabled":True,"image":"web:1","port_base":50100}
    names=executor.supervisor.names
    def running():
        # The create runs after this report read the configuration.
        if not (executor.journal/"create-1.json").exists():
            app_message(executor,"create-1",{"create":entry},app="web",ns="a"*32)
        return names()
    monkeypatch.setattr(executor.supervisor,"names",running)
    for report in [executor.report(),executor.report()]:
        done=[r["id"] for r in report["results"]]
        if "create-1" in done:
            assert "web" in [a["name"] for a in report["apps"]], report
    assert "create-1" in done

def test_create_adds_a_prover_and_refuses_an_invalid_entry(executor):
    entry=packaged(name="proofs",namespace="a"*32,disabled=True,elf_id="b"*64)
    assert app_message(executor,"create-1",{"create":entry},app="proofs",ns="a"*32)==({"created":["proofs"]},None)
    before=executor.apps_file.read_text()
    result,error=app_message(executor,"create-2",{"create":{**entry,"name":"other","elf_id":""}},app="other",ns="a"*32)
    assert error and "elf_id" in str(error) and executor.apps_file.read_text()==before


# ── a restarted bridge ───────────────────────────────────────────────────────

def test_a_restarted_bridge_adopts_its_replicas_with_the_gpus_they_hold(executor):
    app=enable(executor)
    executor.set_app({"app":app,"disabled":False},"start")
    before={c.holder:c.gpus for c in executor.ledger.claims()}
    restarted=new_executor(executor.apps_file.parent)
    assert not restarted.supervisor.names()
    restarted.adopt()
    assert restarted.supervisor.names()=={"proof-0","proof-1"}
    assert {c.holder:c.gpus for c in restarted.ledger.claims()}==before
    for name in ("proof-0","proof-1"):
        assert restarted.supervisor.running(name).spec.gpus==before[f"app:{name}"]
    # The replayed start finds them supervised and binds nothing new.
    assert restarted.set_app({"app":app,"disabled":False},"start-again")["ready"]
    assert restarted.runtimes.read("proof-0").execution.lease_id=="start"


def switch_shim(executor, **settings):
    raw=yaml.safe_load(executor.apps_file.read_text())
    raw.update(settings)
    executor.apps_file.write_text(yaml.safe_dump(raw))


def test_a_new_shim_binary_takes_over_running_replicas(executor):
    # Both replicas keep running under a new shim binary over the same state directory,
    # and adoption moves their records to it.
    app=enable(executor)
    executor.set_app({"app":app,"disabled":False},"start")
    switch_shim(executor,shim_binary="/opt/shim-2/trusted-shim-runtime")
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    assert restarted.supervisor.names()=={"proof-0","proof-1"}
    assert restarted.set_app({"app":app,"disabled":False},"start-again")["ready"]
    for name in ("proof-0","proof-1"):
        moved=restarted.runtimes.read(name)
        assert moved.execution.lease_id=="start" and moved.binary=="/opt/shim-2/trusted-shim-runtime"
        assert moved.spec==shim.binding_hash(specs(restarted)[name])
        assert moved.bound().cluster.shim_binary=="/opt/shim-2/trusted-shim-runtime"
    # Another state directory is another shim's executions: nothing is taken over.
    switch_shim(executor,shim_state_dir=str(executor.apps_file.parent/"other-shim"))
    elsewhere=new_executor(executor.apps_file.parent)
    with pytest.raises(ValueError, match="allocation differs"):
        elsewhere.runtimes.bind(specs(elsewhere)["proof-1"],"start-3")


NETWORK={"gateway_url":"https://control.example","relay_url":"wss://data.example","token_file":"/private/node.jwt",
    "public_key_file":"/private/gateway.pem","issuer":"control"}


def relays(executor, name, *named):
    """What `name`'s record says after `named` relays are set and the bridge restarted."""
    switch_shim(executor,shim_network={**NETWORK,**({"relays":list(named)} if named else {})})
    before=executor.runtimes.read(name)
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    record=restarted.runtimes.read(name)
    assert (record.execution,record.spec)==(before.execution,before.spec)
    # The supervised replica connects with the same settings as its record.
    assert restarted.supervisor.running(name).spec.cluster.shim_network==record.bound().cluster.shim_network
    return record.bound().cluster.shim_network.relays


def test_relays_reach_running_replicas(executor):
    switch_shim(executor,shim_network=NETWORK)
    app=enable(executor)
    executor.set_app({"app":app,"disabled":False},"start")
    assert [relays(executor,"proof-0",*named) for named in (("a","b"),(),("a",))]==[["a","b"],[],["a"]]


def test_the_first_report_after_a_restart_has_what_runs(executor):
    app=enable(executor,replicas=1)
    executor.set_app({"app":app,"disabled":False},"start")
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    assert restarted.report()["apps"][0]["ready"] is False
    restarted.supervisor.settle(5)
    assert restarted.report()["apps"][0]["ready"] is True


def test_a_hanging_probe_does_not_keep_the_report_back(executor):
    import threading
    release=threading.Event()
    enable(executor)
    supervise(executor,specs(executor)["proof-0"])
    executor.supervisor.running("proof-0").step=lambda:release.wait(30)
    start=node.time.monotonic()
    executor.supervisor.settle(0.2)
    assert node.time.monotonic()-start<5
    release.set()


def test_finished_and_reported_jobs_are_not_read_again_after_a_restart(executor,monkeypatch):
    def job(name,state,*,reported=True,lease="l1"):
        directory=executor.jobs_dir/name
        (directory/"out").mkdir(parents=True)
        JobSpec(id=name,batch="training",policy=Batch(image="training:latest"),command=["true"],gpus=0,cpus=1,
                out=str(directory/"out")).write(str(directory/"spec.json"))
        JobStatus(id=name,state=state,submitted_at=1,gpus_requested=0,cpus=1).write(str(directory/"status.json"))
        node.write_json(directory/".fleet-lease.json",{"lease":lease})
        if reported:(directory/f".fleet-reported-{lease}").touch()
    job("job-done",JobState.SUCCEEDED);job("job-unsent",JobState.FAILED,reported=False);job("job-lost",JobState.LOST)
    (executor.jobs_dir/"job-broken").mkdir()
    read=[];status=jobs.JobDirectory.status
    monkeypatch.setattr(jobs.JobDirectory,"status",lambda self:read.append(self.id) or status(self))
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    assert [j["id"] for j in restarted.report()["jobs"]]==["job-unsent"]
    assert "job-done" not in read and {"job-unsent","job-lost"}<=set(read)
    # A job that runs again is another attempt: its directory has changed.
    (executor.jobs_dir/"job-done"/".fleet-reported-l1").unlink()
    assert {j["id"] for j in restarted.report()["jobs"]}=={"job-unsent","job-done"}


def test_adoption_releases_the_claims_nothing_holds(executor):
    app=enable(executor,replicas=1)
    executor.set_app({"app":app,"disabled":False},"start")
    for holder in ("app:gone-0","pod:agents@x","job:no-such-job","disk:agents@nobody","something:else"):
        executor.ledger.adopt(Claim(holder=holder,cpus=1))
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    assert [c.holder for c in restarted.ledger.claims()]==["app:proof-0"]


def test_a_restarted_bridge_adopts_a_job_in_flight(executor,monkeypatch):
    directory=executor.jobs_dir/"job-live"
    (directory/"out").mkdir(parents=True)
    JobSpec(id="job-live",batch="training",policy=Batch(image="training:latest"),command=["true"],gpus=1,cpus=1,
            out=str(directory/"out")).write(str(directory/"spec.json"))
    JobStatus(id="job-live",state=JobState.RUNNING,submitted_at=1,gpus_requested=1,cpus=1,gpus=["5"]).write(str(directory/"status.json"))
    start=Mock();monkeypatch.setattr(jobs.runners,"start",start)
    monkeypatch.setattr(jobs,"_going",lambda _:True)
    restarted=new_executor(executor.apps_file.parent)
    restarted.adopt()
    runner=start.call_args.args[0]
    assert (runner.spec.id,runner.gpus,runner.adopting)==("job-live",["5"],True)
    assert restarted.ledger.get(jobs.holder("job-live")).gpus==["5"]


# ── pods ──────────────────────────────────────────────────────────────────

from fleet_bridge import pods as pods_module  # noqa: E402
from fleet_bridge.ledger import disk_image_bytes  # noqa: E402

SMALL = {"cpus": 0, "cpu_limit": 1, "memory_limit_gb": 1, "disk_gb": 1}


def pod_app(**fields):
    return {"name": "agents", "kind": "app", "runtime": dict(DOCKER), "namespace": "c" * 32, "app": "agents",
            "image": "agent:1", "gpus": 0, "port_base": 0, "container_port": 8080, "user": "1000:1000",
            "pods": {"max": 2, "disk_target": "/home/agent", "shapes": {"small": SMALL}}, **fields}


@pytest.fixture
def agents(executor, monkeypatch):
    configure(executor, pod_app())
    # The images its pods' starts pull, as anyone may.
    executor.pulls = []
    monkeypatch.setattr(shim, "pull_public", lambda name, image: executor.pulls.append((name, image)))
    return executor


def pod_params(executor, desired="running", key="m1", env=None, shape=None, env_once=None, app="agents"):
    entry = next(e for e in yaml.safe_load(executor.apps_file.read_text())["apps"] if e["name"] == app)
    template = pods_module.template_of(entry)
    return {"pod": {"app": app, "key": key}, "revision": pods_module.revision_of(template), "template": template,
            "env": env or {}, "labels": {}, "extensions": {}, "shape": shape or SMALL, "desired": desired,
            **({"env_once": env_once} if env_once else {})}


def set_pod(executor, ident, *args, **kwargs):
    executor.execute({"id": ident, "operation": 8, "parameters": pod_params(executor, *args, **kwargs)})
    done = node.read_json(executor.journal / f"{ident}.json")
    return done["result"], done["error"]


def step(executor, name):
    replica = executor.supervisor.running(name)
    executor.supervisor._record(name, replica, replica.step())


def test_a_pod_start_claims_its_disk_and_run_and_binds_a_generation(agents):
    assert set_pod(agents, "s1", env={"A": "1"}) == ({"pod": "m1", "state": "starting", "generation": 1}, None)
    disk, run = agents.ledger.get("disk:agents@m1"), agents.ledger.get("pod:agents@m1")
    assert disk.disk_bytes == disk_image_bytes(1, 8192) and (disk.cpus, disk.memory_bytes) == (0, 0)
    assert (run.cpus, run.memory_bytes, run.disk_bytes) == (0, GIB, 0)
    assert agents.supervisor.names() == {"agents@m1"}
    record = agents.runtimes.read("agents@m1")
    assert (record.execution.workload, record.execution.allocation_id, record.execution.generation) == ("agents", "m1", 1)
    options = record.request["driver_options"]
    assert options["disks"] == [{"name": "home", "target": "/home/agent", "bytes": disk_image_bytes(1, 8192), "bytes_per_inode": 8192}]
    assert options["network"] == "isolated" and options["isolation"]["read_only_root"]
    assert record.request["environment"]["A"] == "1" and record.request["environment"]["HOME"] == "/home/agent"
    pod = agents.pods.read("agents", "m1")
    assert (pod.desired, pod.state, pod.generation, pod.env) == ("running", "starting", 1, {"A": "1"})


def test_a_pod_started_again_unchanged_is_left_as_it_is(agents):
    set_pod(agents, "s1")
    assert set_pod(agents, "s2") == ({"pod": "m1", "state": "starting", "generation": 1}, None)
    assert agents.runtimes.read("agents@m1").execution.lease_id == "s1" and not agents.invoked


def test_each_new_generation_of_a_pod_first_pulls_its_image_as_anyone_may(agents, monkeypatch):
    set_pod(agents, "s1")
    set_pod(agents, "s2")
    assert agents.pulls == [("agents@m1", "agent:1")], "an unchanged pod is left as it is"
    set_pod(agents, "s3", env={"A": "2"})
    assert agents.pulls == [("agents@m1", "agent:1")] * 2
    # An image no registry gives anyone does not run, whatever the node holds: the pod
    # runs on as it was, and nothing is claimed or bound for it.
    def refused(name, image):
        raise RuntimeError(f"{name}: could not pull image {image}: pull access denied")
    monkeypatch.setattr(shim, "pull_public", refused)
    result, error = set_pod(agents, "s4", env={"A": "3"})
    assert "pull access denied" in error
    assert agents.runtimes.read("agents@m1").execution.generation == 2 and agents.supervisor.names() == {"agents@m1"}
    result, error = set_pod(agents, "n1", key="m2")
    assert "pull access denied" in error
    assert agents.runtimes.read("agents@m2") is None and agents.ledger.get("pod:agents@m2") is None


def test_a_changed_pod_runs_a_new_generation_on_the_same_disk(agents):
    set_pod(agents, "s1")
    result, error = set_pod(agents, "s2", env={"A": "2"})
    assert error is None and result["generation"] == 2
    assert [c["operation"] for c in agents.invoked] == ["delete", "delete"]  # the cleanup, then the shim's confirmation before generation 2
    assert sorted(c.holder for c in agents.ledger.claims()) == ["disk:agents@m1", "pod:agents@m1"]
    assert agents.runtimes.read("agents@m1").request["environment"]["A"] == "2"


def test_a_stopped_pod_keeps_its_disk_only(agents):
    set_pod(agents, "s1")
    assert set_pod(agents, "s2", "stopped") == ({"pod": "m1", "state": "stopped", "generation": 1}, None)
    assert not agents.supervisor.names() and agents.runtimes.read("agents@m1").cleaned
    assert [c.holder for c in agents.ledger.claims()] == ["disk:agents@m1"]
    assert agents.pods.read("agents", "m1").desired == "stopped"
    # Started again, it runs the next generation.
    assert set_pod(agents, "s3")[0]["generation"] == 2


def test_a_deleted_pod_loses_its_disk_records_and_claims(agents, tmp_path):
    set_pod(agents, "s1")
    log_dir = agents.config().cluster.log_dir
    os.makedirs(log_dir, exist_ok=True)
    for name in ("agents@m1.node.log", "agents@m1.node.log.1", "agents@m10.node.log"):
        open(os.path.join(log_dir, name), "w").close()
    assert set_pod(agents, "d1", "deleted") == ({"pod": "m1", "deleted": True}, None)
    operations = [c["operation"] for c in agents.invoked]
    assert operations == ["delete", "delete_disks"]
    assert agents.invoked[1]["execution"] == agents.runtimes.read("agents@m1").execution
    assert not list(agents.ledger.claims()) and agents.pods.read("agents", "m1") is None
    assert sorted(os.listdir(log_dir)) == ["agents@m10.node.log"]
    assert not list(agents.pods.revisions.glob("*.json"))
    # The report carries its deletion for a while; deleting it again does nothing.
    assert [r["state"] for r in agents.report()["pods"]] == ["deleted"]
    assert set_pod(agents, "d2", "deleted") == ({"pod": "m1", "deleted": True}, None)
    # Made again, it goes on counting generations.
    assert set_pod(agents, "s2")[0]["generation"] == 2


def test_env_once_goes_into_one_generation_and_only_its_names_are_kept(agents):
    assert "env_once goes with a start only" in set_pod(agents, "x1", "stopped", env_once={"TOKEN": "t"})[1]
    set_pod(agents, "s1", env_once={"TOKEN": "secret-1"})
    pod = agents.pods.read("agents", "m1")
    assert pod.env_once_keys == ["TOKEN"] and "secret-1" not in str(pod.dump())
    assert agents.runtimes.read("agents@m1").request["environment"]["TOKEN"] == "secret-1"
    # Each start with it is a generation of its own.
    assert set_pod(agents, "s2", env_once={"TOKEN": "secret-2"})[0]["generation"] == 2


def test_a_policy_bound_pod_is_reported_as_its_reservation_for_the_scheduler_to_launch(agents, monkeypatch):
    apps = yaml.safe_load(agents.apps_file.read_text())
    apps.update(shim_daemon=True, shim_openshell={"socket": "/run/openshell.sock", "admission_policy": "approved",
                                                   "ledger_endpoint": "http://127.0.0.1:8905"})
    apps["apps"] = [pod_app(access_policy_sha256="a" * 64, services=["app"])]
    agents.apps_file.write_text(yaml.safe_dump(apps))
    monkeypatch.setattr(shim, "capabilities", lambda _: [*CAPABILITIES, "shim-openshell-access-v1",
                        "shim-openshell-services-v1", shim.POD_NATIVE_DISKS_CAPABILITY])
    # Fleet holds its launch to what it keeps of it, which a one-off environment is not.
    assert "without env_once" in set_pod(agents, "s0", env_once={"TOKEN": "t"})[1]
    monkeypatch.setattr(FakeReplica, "probe", lambda self: self.health(ready=False, allocation_reserved=True))
    assert set_pod(agents, "s1") == ({"pod": "m1", "state": "starting", "generation": 1}, None)
    assert agents.runtimes.read("agents@m1").request is None, "the scheduler, not the node, makes its launch"
    run = agents.ledger.get("pod:agents@m1")
    assert (run.cpus, run.memory_bytes) == (0, GIB), "its shape's CPUs and memory limit"
    step(agents, "agents@m1")
    [instance] = agents.report()["runtime_instances"]
    assert (instance["entry_name"], instance["ready"], instance["execution"]["allocation_id"]) == ("agents", False, "m1")
    monkeypatch.setattr(FakeReplica, "probe", lambda self: self.health(ready=True, allocation_reserved=True))
    step(agents, "agents@m1")
    [instance] = agents.report()["runtime_instances"]
    assert instance["ready"] and instance["services"] == ["app"]


def test_a_pods_first_policy_bound_start_hands_its_disk_over_first(agents, monkeypatch):
    assert set_pod(agents, "s1")[1] is None
    unbound = agents.runtimes.read("agents@m1")
    # Its app becomes policy-bound: the pod moves to that revision at its next start.
    apps = yaml.safe_load(agents.apps_file.read_text())
    apps.update(shim_daemon=True, shim_openshell={"socket": "/run/openshell.sock", "admission_policy": "approved",
                                                   "ledger_endpoint": "http://127.0.0.1:8905"})
    apps["apps"] = [pod_app(access_policy_sha256="a" * 64, services=["app"])]
    agents.apps_file.write_text(yaml.safe_dump(apps))
    bound = [*CAPABILITIES, "shim-openshell-access-v1", "shim-openshell-services-v1", shim.POD_NATIVE_DISKS_CAPABILITY]
    monkeypatch.setattr(shim, "capabilities", lambda _: bound)
    monkeypatch.setattr(FakeReplica, "probe", lambda self: self.health(ready=False, allocation_reserved=True))
    # A node that can't move its disk leaves it running as it was.
    assert "lacks shim-openshell-disk-adoption-v1" in set_pod(agents, "s2")[1]
    assert agents.runtimes.read("agents@m1") == unbound and agents.supervisor.names() == {"agents@m1"}
    bound.append(shim.POD_DISK_ADOPTION_CAPABILITY)
    invoke = shim.invoke
    monkeypatch.setattr(shim, "invoke", lambda *a, **kw: agents.invoked.append(a[3]) or {"adopted": ["home"]}
                        if a[3]["operation"] == "adopt_disks" else invoke(*a, **kw))
    assert set_pod(agents, "s3") == ({"pod": "m1", "state": "starting", "generation": 2}, None)
    # The unbound generation is deleted, then its disk goes to the next one, as the pod's user.
    assert [c["operation"] for c in agents.invoked] == ["delete", "adopt_disks", "delete"]
    adopt = agents.invoked[1]
    assert (adopt["disks"], adopt["user"]) == (["home"], "1000:1000")
    assert adopt["execution"] == replace(unbound.execution, generation=2)
    assert agents.runtimes.read("agents@m1").request is None, "the scheduler makes its launch"
    # Later starts are bound already: nothing moves again.
    agents.invoked.clear()
    assert set_pod(agents, "s4", env={"A": "1"})[1] is None
    assert "adopt_disks" not in [c["operation"] for c in agents.invoked]


def test_a_pod_command_carried_out_before_a_restart_is_not_repeated(agents):
    params = pod_params(agents, env_once={"TOKEN": "t"})
    first = agents.set_pod(params, "s1")
    assert agents.set_pod(params, "s1") == first
    assert agents.runtimes.read("agents@m1").execution.generation == 1 and not agents.invoked


def test_an_app_holds_at_most_its_pods(agents):
    set_pod(agents, "s1", key="m1")
    set_pod(agents, "s2", key="m2", desired="stopped")
    result, error = set_pod(agents, "s3", key="m3")
    assert "most pods (2)" in error and agents.pods.read("agents", "m3") is None


def test_a_pods_disk_does_not_shrink(agents):
    set_pod(agents, "s1", shape={**SMALL, "disk_gb": 2})
    result, error = set_pod(agents, "s2", shape=SMALL)
    assert "does not shrink" in error
    assert agents.ledger.get("disk:agents@m1").disk_bytes == disk_image_bytes(2, 8192)
    # It grows in place.
    assert set_pod(agents, "s3", shape={**SMALL, "disk_gb": 3})[1] is None
    assert agents.ledger.get("disk:agents@m1").disk_bytes == disk_image_bytes(3, 8192)


def test_a_pod_the_node_has_no_room_for_claims_no_run(agents):
    result, error = set_pod(agents, "s1", shape={**SMALL, "memory_limit_gb": 65})
    assert "no room" in error and "memory" in error
    assert agents.ledger.get("pod:agents@m1") is None and not agents.supervisor.names()


def test_only_a_pod_mode_app_has_pods(executor):
    result, error = set_pod(executor, "s1", app="proof")
    assert "not an app with pods" in error


def test_disabling_a_pod_mode_app_stops_its_pods(agents):
    set_pod(agents, "s1", key="m1")
    set_pod(agents, "s2", key="m2")
    entry = yaml.safe_load(agents.apps_file.read_text())["apps"][0]
    assert agents.set_app({"app": entry, "disabled": True})["cleaned"]
    assert not agents.supervisor.names()
    assert sorted(c.holder for c in agents.ledger.claims()) == ["disk:agents@m1", "disk:agents@m2"]
    assert {m.desired for m in agents.pods.all()} == {"stopped"}


def test_removing_a_pod_mode_app_stops_its_pods_and_deleting_it_removes_them(agents):
    set_pod(agents, "s1")
    assert app_message(agents, "remove-1", {"remove": True}, app="agents", ns="c" * 32) == ({"removed": ["agents"]}, None)
    assert not agents.supervisor.names() and [c.holder for c in agents.ledger.claims()] == ["disk:agents@m1"]
    assert agents.pods.read("agents", "m1").state == "stopped"
    configure(agents, pod_app())
    result, error = app_message(agents, "remove-2", {"remove": True, "delete": {}}, app="agents", ns="c" * 32)
    assert error is None and result["removed"] == ["agents"]
    assert "delete_disks" in [c["operation"] for c in agents.invoked]
    assert not list(agents.ledger.claims()) and not list(agents.pods.all())


def test_a_pod_mode_entry_is_ready_and_started_and_cleaned_once_its_pods_stop(agents):
    # The scheduler starts no replicas of it: an enabled entry is as it should be.
    set_pod(agents, "s1")
    [entry] = agents.report()["apps"]
    assert entry["ready"] and entry["started"] and not entry["cleaned"]
    raw = yaml.safe_load(agents.apps_file.read_text())["apps"][0]
    agents.set_app({"app": raw, "disabled": True})
    [entry] = agents.report()["apps"]
    assert entry["cleaned"]


def test_a_pod_whose_revision_is_gone_stops_without_its_template(agents):
    set_pod(agents, "s1")
    gone = {**pod_params(agents, "stopped"), "template": None, "shape": None}
    agents.execute({"id": "s2", "operation": 8, "parameters": gone})
    done = node.read_json(agents.journal / "s2.json")
    assert done["error"] is None and done["result"]["state"] == "stopped"
    # A start needs its revision's template.
    start = {**gone, "desired": "running"}
    agents.execute({"id": "s3", "operation": 8, "parameters": start})
    assert "needs its revision's template" in node.read_json(agents.journal / "s3.json")["error"]


def test_reports_carry_pod_rows_and_list_every_pod_now_and_then(agents, monkeypatch):
    set_pod(agents, "s1")
    first = agents.report()
    assert first["pods_full"] and [(r["key"], r["state"]) for r in first["pods"]] == [("m1", "starting")]
    # Its node log is where the node reads its logs from; the app runs no replica of its own.
    [entry] = [a for a in first["apps"] if a["name"] == "agents"]
    assert entry["logs"] == [os.path.join(agents.config().cluster.log_dir, "agents@m1.node.log")]
    step(agents, "agents@m1")
    second = agents.report()
    assert not second["pods_full"] and [(r["key"], r["state"]) for r in second["pods"]] == [("m1", "running")]
    # A ready pod's execution is a runtime instance of its app's entry.
    [instance] = second["runtime_instances"]
    assert instance["entry_name"] == "agents" and instance["execution"]["allocation_id"] == "m1"
    # Unchanged for the window, its row goes; the next full listing carries it again.
    pod = agents.pods.read("agents", "m1")
    pod.updated_at -= pods_module.CHANGED_WINDOW_S + 1
    agents.pods.write(pod)
    reports = [agents.report() for _ in range(pods_module.FULL_LISTING_EVERY)]
    # One report in FULL_LISTING_EVERY lists every pod again; the others carry no row.
    [third] = [r for r in reports if r["pods_full"]]
    assert all(r["pods"] == [] for r in reports if r is not third)
    assert third["pods_full"] and [r["key"] for r in third["pods"]] == ["m1"]


def test_a_restarted_bridge_adopts_its_running_pods(agents):
    set_pod(agents, "s1")
    set_pod(agents, "s2", key="m2")
    set_pod(agents, "s3", key="m2", desired="stopped")
    restarted = new_executor(agents.apps_file.parent)
    restarted.adopt()
    assert restarted.supervisor.names() == {"agents@m1"}
    assert sorted(c.holder for c in restarted.ledger.claims()) == ["disk:agents@m1", "disk:agents@m2", "pod:agents@m1"]


def test_relays_and_a_new_shim_reach_running_pods(agents):
    switch_shim(agents, shim_network=NETWORK)
    set_pod(agents, "s1")
    assert [relays(agents, "agents@m1", *named) for named in (("a", "b"), ())] == [["a", "b"], []]
    switch_shim(agents, shim_binary="/opt/shim-2/trusted-shim-runtime")
    relays(agents, "agents@m1")
    record = agents.runtimes.read("agents@m1")
    assert record.binary == record.bound().cluster.shim_binary == "/opt/shim-2/trusted-shim-runtime"
    # A start sent again changes nothing: it is still the same pod.
    restarted = new_executor(agents.apps_file.parent)
    restarted.adopt()
    set_pod(restarted, "s2")
    assert restarted.runtimes.read("agents@m1").execution == record.execution


def test_reported_proofs(executor, tmp_path):
    # An app's own proofs, each a file in its entry's reports directory, go out with the
    # report until the scheduler acknowledges them; a file that is no report is set aside.
    data = tmp_path / "data"
    reports = data / "reports"
    reports.mkdir(parents=True)
    enable(executor, volumes=[str(data)], reports=str(reports))
    good = {"id": "block-1", "program": "reth", "kind": "compressed", "ziren": "v2.0.0",
            "state": "succeeded", "cycles": 812, "prove_ms": 41250, "finished_ms": 1765600000000}
    (reports / "a.json").write_text(node.json.dumps(good))
    (reports / "b.json").write_text(node.json.dumps({**good, "id": "x", "kind": "snark"}))
    (reports / "c.tmp").write_text("half written")
    assert executor.report()["proof_records"] == [{"entry": "proof", **good}]
    assert sorted(p.name for p in reports.iterdir()) == ["a.json", "b.bad", "c.tmp"]
    executor.proof_acknowledged("proof/block-1")
    assert not (reports / "a.json").exists()
    assert "proof_records" not in executor.report()


def test_reports_inside_writable_volumes(tmp_path):
    from fleet_bridge.model import AppSpec, ModelError, from_dict as load
    entry = packaged(name="proof", namespace="a"*32, app="eth", elf_id="b"*64)
    for volumes, reports in [(["/srv/a"], "/srv/b/reports"), (["/srv/a:ro"], "/srv/a/reports"),
                             (["/srv/a"], "/srv/a/../b"), (["{proof_storage_root}"], "/srv/a/r")]:
        with pytest.raises(ModelError, match="reports"):
            load(AppSpec, {**entry, "volumes": volumes, "reports": reports})
    assert load(AppSpec, {**entry, "volumes": ["/srv/a:rw"], "reports": "/srv/a/reports"}).reports == "/srv/a/reports"
