"""Pod records, the revisions they run, and what a start launches."""
import json
import time
from dataclasses import replace

import pytest

from fleet_bridge import pods, shim
from fleet_bridge.ledger import disk_image_bytes
from fleet_bridge.pods import Pod, Pods, launch_spec, revision_of, template_of
from fleet_bridge.model import AppSpec, ControlPlaneConfig, PodShape, ModelError, RuntimeIdentity

SHAPE = PodShape(cpus=0, cpu_limit=1, memory_limit_gb=1, disk_gb=5)
REVISION = "0" * 64

# The contract's test vector: the scheduler computes the same revision for this template.
VECTOR = json.loads('{"name":"a","image":"x:1","port_base":0,"pods":{"max":1,"disk_target":"/home/agent",'
                    '"shapes":{"s":{"cpus":0,"memory_limit_gb":1,"disk_gb":1}}},"user":"1000:1000"}')
VECTOR_CANONICAL = ('{"image":"x:1","name":"a","pods":{"disk_target":"/home/agent","max":1,"shapes":{"s":{"cpus":0,'
                    '"disk_gb":1,"memory_limit_gb":1}}},"port_base":0,"user":"1000:1000"}')
VECTOR_REVISION = "a38905a0f2fc3c505e41f3a6d96c9c473df8413e7615eb9a458259a4c5979b88"


def pod(key="m1", **fields):
    return Pod(app="agents", key=key, revision=REVISION, shape=SHAPE, **fields)


def test_the_revision_of_the_contracts_test_vector():
    assert pods.canonical(VECTOR).decode() == VECTOR_CANONICAL
    assert revision_of(VECTOR) == VECTOR_REVISION
    # Non-ASCII is hashed as UTF-8, not escaped.
    assert pods.canonical({"k": "é"}) == '{"k":"é"}'.encode()


def test_a_template_leaves_out_what_places_or_schedules_the_app():
    entry = {**VECTOR, "disabled": True, "priority": 5, "replicas": 0, "machine": "box"}
    assert template_of(entry) == VECTOR and revision_of(template_of(entry)) == VECTOR_REVISION


@pytest.mark.parametrize("fields", [
    {"app": "bad/app"}, {"key": "Upper"}, {"key": "-lead"}, {"key": "x" * 64}, {"revision": "abc"},
    {"desired": "deleted"},
])
def test_a_pod_record_is_validated(fields):
    with pytest.raises(ModelError):
        Pod(**{"app": "agents", "key": "m1", "revision": REVISION, "shape": SHAPE, **fields})


def test_a_pod_is_named_and_held_by_its_app_and_key():
    m = pod()
    assert (m.name, m.run_holder, m.disk_holder) == ("agents@m1", "pod:agents@m1", "disk:agents@m1")


def test_observing_records_only_a_change():
    m = pod()
    assert m.observe("running") and m.updated_at > 0
    at = m.updated_at
    assert not m.observe("running") and m.updated_at == at
    assert m.observe("starting", error="probe failed", exit={"code": 1, "oom_killed": False})
    # A later observation without an exit keeps the last one.
    assert m.observe("running") and m.exit == {"code": 1, "oom_killed": False}
    row = m.row()
    assert row["state"] == "running" and row["exit"]["code"] == 1 and "error" not in row
    # The report carries only the exit fields the node's report has.
    exit = {"code": 0, "oom_killed": False, "finished_at": "2026-12-05T08:53:02Z", "started_at": "2026-12-05T08:51:10Z"}
    assert m.observe("stopped", exit=exit) and m.exit == exit
    assert m.row()["exit"] == {"code": 0, "oom_killed": False, "finished_at": "2026-12-05T08:53:02Z"}


def test_a_running_pod_keeps_when_it_first_answered_idle():
    m = pod()
    assert m.observe("running") and m.idle_since is None and "idle_since" not in m.row()
    assert m.observe("running", idle=True)
    since = m.idle_since
    assert since and m.row()["idle_since"] == since
    assert not m.observe("running", idle=True) and m.idle_since == since
    # Busy again, or no longer running, and it is not idle.
    assert m.observe("running") and m.idle_since is None
    m.observe("running", idle=True)
    assert m.observe("stopped", idle=True) and m.idle_since is None


def test_the_store_writes_reads_lists_and_deletes_pods(tmp_path):
    store = Pods(tmp_path / "pods")
    store.write(pod("m1", env={"A": "1"}))
    store.write(pod("m2"))
    store.write(Pod(app="other", key="m1", revision=REVISION, shape=SHAPE))
    assert store.read("agents", "m1").env == {"A": "1"} and store.read("agents", "m3") is None
    assert [m.name for m in store.all()] == ["agents@m1", "agents@m2", "other@m1"]
    assert [m.name for m in store.all("agents")] == ["agents@m1", "agents@m2"]
    with pytest.raises(ValueError):
        store.read("agents", "../x")
    store.delete(store.read("agents", "m2"))
    assert [m.name for m in store.all("agents")] == ["agents@m1"]
    store.remove_app("other")
    assert [m.name for m in store.all()] == ["agents@m1"]


def test_rows_carry_changed_pods_every_pod_when_full_and_deletions_for_a_while(tmp_path):
    store = Pods(tmp_path / "pods")
    now = time.time()
    fresh, old = pod("m1", updated_at=now), pod("m2", updated_at=now - pods.CHANGED_WINDOW_S - 1)
    assert [r["key"] for r in store.rows([fresh, old], full=False, now=now)] == ["m1"]
    assert [r["key"] for r in store.rows([fresh, old], full=True, now=now)] == ["m1", "m2"]
    store.write(old)
    store.delete(old)
    assert [(r["key"], r["state"]) for r in store.rows([], full=False, now=time.time())] == [("m2", "deleted")]
    later = time.time() + pods.CHANGED_WINDOW_S + 1
    assert store.rows([], full=True, now=later) == []


def test_a_revision_is_kept_only_under_its_own_hash_and_while_pinned(tmp_path):
    store = Pods(tmp_path / "pods")
    with pytest.raises(ValueError, match="does not match"):
        store.put_revision("1" * 64, VECTOR)
    store.put_revision(VECTOR_REVISION, VECTOR)
    assert store.template(VECTOR_REVISION) == VECTOR
    with pytest.raises(ValueError):
        store.template("../../x")
    other = {**VECTOR, "image": "x:2"}
    store.put_revision(revision_of(other), other)
    store.write(Pod(app="agents", key="m1", revision=VECTOR_REVISION, shape=SHAPE))
    store.drop_unpinned()
    assert sorted(p.stem for p in store.revisions.glob("*.json")) == [VECTOR_REVISION]


TEMPLATE = {"name": "agents", "kind": "app", "runtime": {"executor": "shim", "driver": "docker"}, "image": "agent:1",
            "gpus": 0, "port_base": 0, "container_port": 8080, "user": "1000:1000", "env": {"A": "template", "B": "template"},
            "pods": {"max": 10, "disk_target": "/home/agent", "shapes": {"small": SHAPE.dump()}}}
CLUSTER = ControlPlaneConfig(shim_binary="/opt/shim", shim_state_dir="/var/lib/shim")


def test_a_start_launches_the_template_with_the_pods_environment_shape_and_disk():
    m = pod(env={"B": "pod", "C": "pod"})
    spec = launch_spec(m, TEMPLATE, CLUSTER, {"C": "once"})
    assert spec.name == "agents@m1" and spec.allocation_id == "m1" and spec.pod == "m1"
    assert spec.app.env == {"A": "template", "B": "pod", "C": "once"}
    assert (spec.app.cpus, spec.app.cpu_limit, spec.app.memory_limit_gb, spec.app.replicas) == (0, 1, 1, 0)
    assert spec.disk_bytes == disk_image_bytes(SHAPE.disk_gb, 8192)
    bound = spec.__class__(**{**spec.__dict__, "execution": RuntimeIdentity(
        namespace="0" * 32, workload="agents", allocation_id="m1", lease_id="c1", generation=1, node_id="n"),
        "launch_revision": shim.LAUNCH_REVISION})
    request = shim.launch_request(bound)
    assert request["environment"]["HOME"] == request["environment"]["TMPDIR"] == "/home/agent"
    assert request["driver_options"]["disks"] == [{"name": "home", "target": "/home/agent", "bytes": spec.disk_bytes,
                                                   "bytes_per_inode": 8192}]
    # A shape may set its own ratio, a power of two from 1 KiB to 64 KiB.
    dense = replace(m, shape=PodShape.load({**SHAPE.dump(), "bytes_per_inode": 4096}))
    assert launch_spec(dense, TEMPLATE, CLUSTER).disk_bytes == disk_image_bytes(SHAPE.disk_gb, 4096) > spec.disk_bytes
    for bad in (3000, 512, 131072):
        with pytest.raises(ModelError):
            PodShape.load({**SHAPE.dump(), "bytes_per_inode": bad})
    assert "bytes_per_inode" not in SHAPE.dump(), "a shape without it dumps as before"


def test_a_generation_differs_with_what_it_runs_and_its_one_time_environment():
    m = pod(env={"A": "1"})
    base = launch_spec(m, TEMPLATE, CLUSTER)
    assert shim.binding_hash(base) == shim.binding_hash(launch_spec(m, TEMPLATE, CLUSTER))
    assert shim.binding_hash(base) != shim.binding_hash(launch_spec(m, TEMPLATE, CLUSTER, {"T": "x"}))
    assert pods.changed(m, REVISION, {"A": "1"}, SHAPE, {}) is False
    assert pods.changed(m, REVISION, {"A": "2"}, SHAPE, {})
    assert pods.changed(m, REVISION, {"A": "1"}, SHAPE, {"T": "x"})


def test_a_revision_that_is_not_pod_mode_launches_nothing():
    template = {k: v for k, v in TEMPLATE.items() if k != "pods"}
    with pytest.raises(ValueError, match="not an app with pods"):
        launch_spec(pod(), template, CLUSTER)


def test_a_pod_runs_the_template_the_scheduler_sends_which_needs_an_image_and_a_user():
    # An app's entry may leave image and user to its pods; a pod's user is never root.
    bare = {k: v for k, v in TEMPLATE.items() if k not in ("image", "user")}
    assert AppSpec.load({**bare, "name": "agents"}).pods is not None
    for user in ("0:0", "1000:0", "agent"):
        with pytest.raises(ModelError):
            AppSpec.load({**TEMPLATE, "name": "agents", "user": user})
    with pytest.raises(ValueError, match="image as a numeric user"):
        launch_spec(pod(), bare, CLUSTER)
    # The scheduler merges the pod's own launch into the template it sends.
    own = {**bare, "image": "openclaw:1", "user": "1000:1000", "entrypoint": "sh", "health_path": "/ready",
           "pods": {**bare["pods"], "disk_target": "/home/node"}}
    spec = launch_spec(pod(), own, CLUSTER)
    assert (spec.app.image, spec.app.user, spec.app.entrypoint, spec.app.health_path, spec.app.pods.disk_target) == (
        "openclaw:1", "1000:1000", "sh", "/ready", "/home/node")


def test_a_policy_bound_pod_reserves_its_shape_and_the_scheduler_launches_it():
    bound = {**TEMPLATE, "access_policy_sha256": "a" * 64, "services": ["app"]}
    shape = PodShape(cpus=2, cpu_limit=4, memory_gb=1, memory_limit_gb=2, disk_gb=5)
    spec = launch_spec(replace(pod(), shape=shape), bound, CLUSTER)
    assert spec.app.native_access and spec.app.pods is not None
    # Its node reserves what the scheduler counts; the launch's limits are the scheduler's.
    assert (spec.app.cpus, spec.app.memory_gb, spec.app.cpu_limit, spec.app.memory_limit_gb) == (2, 2, None, None)
    assert spec.disk_bytes == disk_image_bytes(5, 8192)
    assert shim.POD_NATIVE_DISKS_CAPABILITY in shim.required_capabilities(spec)
    assert isinstance(shim.replica(None, spec, []), shim.ProvisionedReplica)
    # It runs its image's own entrypoint and workdir, as its policy's user; no mounts.
    for field, value in (("entrypoint", "sh"), ("workdir", "/w"), ("mounts", [{"name": "d", "target": "/d"}])):
        with pytest.raises(ModelError):
            AppSpec.load({**bound, field: value})


def test_a_bound_pod_apps_entry_may_name_a_bearer_env_for_its_unbound_pods():
    # The node holds the app's entry; the scheduler drops bearer_env from a bound pod's launch.
    chat = {"ingress": {"app": {"paths": ["/v1/chat"], "methods": ["POST"], "bearer_env": "A", "single_use": True}}}
    bound = {**TEMPLATE, "access_policy_sha256": "a" * 64, "services": ["app"], **chat}
    assert AppSpec.load(bound).native_access


def test_an_apps_pods_may_set_idle_stop_s_of_a_minute_to_a_week():
    from fleet_bridge.model import PodMode
    mode = {"max": 1, "disk_target": "/home/agent", "shapes": {"small": {"cpus": 0.5, "memory_limit_gb": 1, "disk_gb": 1}}}
    assert PodMode.load(mode).idle_stop_s is None
    assert PodMode.load({**mode, "idle_stop_s": 600}).idle_stop_s == 600
    for bad in (59, 604801):
        with pytest.raises(ModelError):
            PodMode.load({**mode, "idle_stop_s": bad})
