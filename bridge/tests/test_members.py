"""Member records, the revisions they run, and what a start launches."""
import json
import time
from dataclasses import replace

import pytest

from fleet_bridge import members, shim
from fleet_bridge.ledger import disk_image_bytes
from fleet_bridge.members import Member, Members, launch_spec, revision_of, template_of
from fleet_bridge.model import ControlPlaneConfig, MemberShape, ModelError, RuntimeIdentity

SHAPE = MemberShape(cpus=0, cpu_limit=1, memory_limit_gb=1, disk_gb=5)
REVISION = "0" * 64

# The contract's test vector: the scheduler computes the same revision for this template.
VECTOR = json.loads('{"name":"a","image":"x:1","port_base":0,"members":{"max":1,"disk_target":"/home/agent",'
                    '"shapes":{"s":{"cpus":0,"memory_limit_gb":1,"disk_gb":1}}},"user":"1000:1000"}')
VECTOR_CANONICAL = ('{"image":"x:1","members":{"disk_target":"/home/agent","max":1,"shapes":{"s":{"cpus":0,"disk_gb":1,'
                    '"memory_limit_gb":1}}},"name":"a","port_base":0,"user":"1000:1000"}')
VECTOR_REVISION = "059d72e3fa6d4907a79c44244e5616d2b58c80670da2b95e19db8baf46f5933b"


def member(key="m1", **fields):
    return Member(app="agents", key=key, revision=REVISION, shape=SHAPE, **fields)


def test_the_revision_of_the_contracts_test_vector():
    assert members.canonical(VECTOR).decode() == VECTOR_CANONICAL
    assert revision_of(VECTOR) == VECTOR_REVISION
    # Non-ASCII is hashed as UTF-8, not escaped.
    assert members.canonical({"k": "é"}) == '{"k":"é"}'.encode()


def test_a_template_leaves_out_what_places_or_schedules_the_app():
    entry = {**VECTOR, "disabled": True, "priority": 5, "replicas": 0, "machine": "box"}
    assert template_of(entry) == VECTOR and revision_of(template_of(entry)) == VECTOR_REVISION


@pytest.mark.parametrize("fields", [
    {"app": "bad/app"}, {"key": "Upper"}, {"key": "-lead"}, {"key": "x" * 64}, {"revision": "abc"},
    {"desired": "deleted"},
])
def test_a_member_record_is_validated(fields):
    with pytest.raises(ModelError):
        Member(**{"app": "agents", "key": "m1", "revision": REVISION, "shape": SHAPE, **fields})


def test_a_member_is_named_and_held_by_its_app_and_key():
    m = member()
    assert (m.name, m.run_holder, m.disk_holder) == ("agents@m1", "member:agents@m1", "disk:agents@m1")


def test_observing_records_only_a_change():
    m = member()
    assert m.observe("running") and m.updated_at > 0
    at = m.updated_at
    assert not m.observe("running") and m.updated_at == at
    assert m.observe("starting", error="probe failed", exit={"code": 1, "oom_killed": False})
    # A later observation without an exit keeps the last one.
    assert m.observe("running") and m.exit == {"code": 1, "oom_killed": False}
    row = m.row()
    assert row["state"] == "running" and row["exit"]["code"] == 1 and "error" not in row


def test_the_store_writes_reads_lists_and_deletes_members(tmp_path):
    store = Members(tmp_path / "members")
    store.write(member("m1", env={"A": "1"}))
    store.write(member("m2"))
    store.write(Member(app="other", key="m1", revision=REVISION, shape=SHAPE))
    assert store.read("agents", "m1").env == {"A": "1"} and store.read("agents", "m3") is None
    assert [m.name for m in store.all()] == ["agents@m1", "agents@m2", "other@m1"]
    assert [m.name for m in store.all("agents")] == ["agents@m1", "agents@m2"]
    with pytest.raises(ValueError):
        store.read("agents", "../x")
    store.delete(store.read("agents", "m2"))
    assert [m.name for m in store.all("agents")] == ["agents@m1"]
    store.remove_app("other")
    assert [m.name for m in store.all()] == ["agents@m1"]


def test_rows_carry_changed_members_every_member_when_full_and_deletions_for_a_while(tmp_path):
    store = Members(tmp_path / "members")
    now = time.time()
    fresh, old = member("m1", updated_at=now), member("m2", updated_at=now - members.CHANGED_WINDOW_S - 1)
    assert [r["key"] for r in store.rows([fresh, old], full=False, now=now)] == ["m1"]
    assert [r["key"] for r in store.rows([fresh, old], full=True, now=now)] == ["m1", "m2"]
    store.write(old)
    store.delete(old)
    assert [(r["key"], r["state"]) for r in store.rows([], full=False, now=time.time())] == [("m2", "deleted")]
    later = time.time() + members.CHANGED_WINDOW_S + 1
    assert store.rows([], full=True, now=later) == []


def test_a_revision_is_kept_only_under_its_own_hash_and_while_pinned(tmp_path):
    store = Members(tmp_path / "members")
    with pytest.raises(ValueError, match="does not match"):
        store.put_revision("1" * 64, VECTOR)
    store.put_revision(VECTOR_REVISION, VECTOR)
    assert store.template(VECTOR_REVISION) == VECTOR
    with pytest.raises(ValueError):
        store.template("../../x")
    other = {**VECTOR, "image": "x:2"}
    store.put_revision(revision_of(other), other)
    store.write(Member(app="agents", key="m1", revision=VECTOR_REVISION, shape=SHAPE))
    store.drop_unpinned()
    assert sorted(p.stem for p in store.revisions.glob("*.json")) == [VECTOR_REVISION]


TEMPLATE = {"name": "agents", "kind": "app", "runtime": {"executor": "shim", "driver": "docker"}, "image": "agent:1",
            "gpus": 0, "port_base": 0, "container_port": 8080, "user": "1000:1000", "env": {"A": "template", "B": "template"},
            "members": {"max": 10, "disk_target": "/home/agent", "shapes": {"small": SHAPE.dump()}}}
CLUSTER = ControlPlaneConfig(shim_binary="/opt/shim", shim_state_dir="/var/lib/shim")


def test_a_start_launches_the_template_with_the_members_environment_shape_and_disk():
    m = member(env={"B": "member", "C": "member"})
    spec = launch_spec(m, TEMPLATE, CLUSTER, {"C": "once"})
    assert spec.name == "agents@m1" and spec.allocation_id == "m1" and spec.member == "m1"
    assert spec.app.env == {"A": "template", "B": "member", "C": "once"}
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
    dense = replace(m, shape=MemberShape.load({**SHAPE.dump(), "bytes_per_inode": 4096}))
    assert launch_spec(dense, TEMPLATE, CLUSTER).disk_bytes == disk_image_bytes(SHAPE.disk_gb, 4096) > spec.disk_bytes
    for bad in (3000, 512, 131072):
        with pytest.raises(ModelError):
            MemberShape.load({**SHAPE.dump(), "bytes_per_inode": bad})
    assert "bytes_per_inode" not in SHAPE.dump(), "a shape without it dumps as before"


def test_a_generation_differs_with_what_it_runs_and_its_one_time_environment():
    m = member(env={"A": "1"})
    base = launch_spec(m, TEMPLATE, CLUSTER)
    assert shim.binding_hash(base) == shim.binding_hash(launch_spec(m, TEMPLATE, CLUSTER))
    assert shim.binding_hash(base) != shim.binding_hash(launch_spec(m, TEMPLATE, CLUSTER, {"T": "x"}))
    assert members.changed(m, REVISION, {"A": "1"}, SHAPE, {}) is False
    assert members.changed(m, REVISION, {"A": "2"}, SHAPE, {})
    assert members.changed(m, REVISION, {"A": "1"}, SHAPE, {"T": "x"})


def test_a_revision_that_is_not_member_mode_launches_nothing():
    template = {k: v for k, v in TEMPLATE.items() if k != "members"}
    with pytest.raises(ValueError, match="not a member-mode app"):
        launch_spec(member(), template, CLUSTER)
