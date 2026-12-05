"""What a launch asks of the shim for isolation, rotated logs, the isolated network and a
pod's disk, and what a node's shim must support for each."""
import copy
from dataclasses import replace
from unittest.mock import Mock

import pytest

from fleet_bridge import pods, reconcile, shim
from fleet_bridge.ledger import disk_image_bytes
from fleet_bridge.model import POD_ISOLATION, ControlPlaneConfig, PodShape, ModelError

DOCKER = {"executor": "shim", "driver": "docker"}
CLUSTER = {"shim_binary": "/opt/trusted-shim-runtime", "shim_state_dir": "/var/lib/trusted-shim", "shim_daemon": True}
WEB = {"name": "web", "kind": "app", "image": "web:1", "gpus": 0, "cpus": 1, "port_base": 18080,
       "command": ["serve", "{port}"], "runtime": DOCKER}
AGENTS = {"name": "agents", "kind": "app", "image": "agent:1", "gpus": 0, "cpus": 0, "cpu_limit": 1, "memory_gb": 0.5,
          "memory_limit_gb": 1, "port_base": 0, "container_port": 8080, "user": "1000:1000", "runtime": DOCKER,
          "env": {"MODE": "agent"},
          "pods": {"max": 10, "disk_target": "/home/agent",
                      "shapes": {"small": {"cpus": 0, "cpu_limit": 1, "memory_limit_gb": 1, "memory_gb": 0.5, "disk_gb": 5}}}}


def bound(tmp_path, entry, revision=shim.LAUNCH_REVISION, **cluster):
    spec = reconcile.replica_specs(reconcile.load_apps({**CLUSTER, **cluster, "apps": [entry]}))[f"{entry['name']}-0"]
    return shim.RuntimeBook(tmp_path / "book").bind(spec, "launch", revision=revision)


def pod(tmp_path, key="alice", env=None, env_once=None, template=AGENTS):
    template = pods.template_of(template)
    record = pods.Pod(app="agents", key=key, revision=pods.revision_of(template),
                            shape=PodShape.load(template["pods"]["shapes"]["small"]), env=env or {})
    spec = pods.launch_spec(record, template, reconcile.load_apps({**CLUSTER, "apps": []}).cluster, env_once)
    return shim.RuntimeBook(tmp_path / "book").bind(spec, "start")


def test_a_revision_3_docker_launch_rotates_its_log_and_an_earlier_one_does_not(tmp_path):
    options = shim.launch_request(bound(tmp_path, WEB))["driver_options"]
    assert options["log"] == shim.LOG_LIMIT == {"bytes": 16 * 2**20, "files": 3}
    # A launch bound at revision 2 (a shim without isolation) replays exactly what it was.
    older = shim.launch_request(bound(tmp_path / "two", WEB, revision=2))["driver_options"]
    assert not {"log", "isolation", "network", "disks"} & set(older)
    # Nothing else changes with the revision: no isolation an entry did not ask for.
    assert not {"isolation", "network", "disks"} & set(options)


def test_an_entry_s_isolation_and_isolated_network_reach_the_shim_and_need_its_support(tmp_path):
    entry = {**WEB, "network": "isolated",
             "isolation": {"read_only_root": True, "tmpfs_mb": {"/tmp": 64, "/run": 1}, "capabilities": ["NET_BIND_SERVICE"], "pids": 256}}
    spec = bound(tmp_path, entry)
    options = shim.launch_request(spec)["driver_options"]
    assert options["isolation"] == {"read_only_root": True, "tmpfs": {"/tmp": 64 * 2**20, "/run": 2**20},
                                    "capabilities": ["NET_BIND_SERVICE"], "pids": 256}
    # The isolated network still publishes the app's port to the node, which the data router reaches.
    assert options["network"] == "isolated" and options["port"] == 18080
    assert shim.ISOLATION_CAPABILITY in shim.required_capabilities(spec)
    assert shim.ISOLATION_CAPABILITY not in shim.required_capabilities(bound(tmp_path / "plain", WEB))
    for bad in ({"pids": 1}, {"tmpfs_mb": {"tmp": 1}}, {"tmpfs_mb": {"/tmp": 0}}, {"capabilities": ["net_admin"]},
                {"capabilities": ["CHOWN", "CHOWN"]}):
        with pytest.raises(ValueError):
            reconcile.load_apps({**CLUSTER, "apps": [{**WEB, "isolation": bad}]})
    with pytest.raises(ValueError, match="isolation applies to shim Docker"):
        reconcile.load_apps({**CLUSTER, "shim_openshell": {"socket": "/run/o.sock", "admission_policy": "approved",
            "ledger_endpoint": "http://127.0.0.1:8905"}, "apps": [{**WEB, "cpus": 1, "memory_gb": 1, "port_base": None,
            "runtime": {"executor": "shim", "driver": "openshell"}, "isolation": {}}]})


def test_a_pod_launch_is_isolated_on_the_isolated_network_with_its_disk_as_home(tmp_path):
    spec = pod(tmp_path, env={"TOKEN": "pod"})
    request = shim.launch_request(spec)
    options = request["driver_options"]
    # Its execution is the pod's: the app's workload, the pod's key.
    assert (spec.name, spec.execution.workload, spec.execution.allocation_id, spec.execution.generation) == (
        "agents@alice", "agents", "alice", 1)
    assert options["isolation"] == POD_ISOLATION.to_shim()
    assert options["network"] == "isolated" and options["log"] == shim.LOG_LIMIT
    assert options["disks"] == [{"name": "home", "target": "/home/agent", "bytes": disk_image_bytes(5, 8192), "bytes_per_inode": 8192}]
    assert (options["port"], options["container_port"], options["user"], options["gpus"]) == (0, 8080, "1000:1000", [])
    # Its home and temporary files are on its disk; its own variables over the app's.
    assert request["environment"] == {"MODE": "agent", "TOKEN": "pod", "HOME": "/home/agent", "TMPDIR": "/home/agent"}
    assert request["limits"] == {"cpu_millicores": 1000, "memory_bytes": 2**30, "cpu_shares": shim.UNRESERVED_CPU_SHARES}
    assert {shim.PODS_CAPABILITY, shim.ISOLATION_CAPABILITY} <= shim.required_capabilities(spec)
    # It runs on its disk: a launch without one is refused.
    with pytest.raises(ValueError, match="launches with its disk"):
        shim.launch_request(replace(spec, disk_bytes=None))
    # What it runs once: in this generation's request, and its binding.
    once = pod(tmp_path / "once", env_once={"SEED": "s3cret"})
    assert shim.launch_request(once)["environment"]["SEED"] == "s3cret" and once.config["env_once"] == ["SEED"]


def test_pod_mode_is_for_isolated_docker_apps_on_automatic_ports():
    reconcile.load_apps({**CLUSTER, "apps": [AGENTS]})
    for change in ({"kind": "ziren-cpu", "elf_id": "a" * 64}, {"gpus": 1}, {"replicas": 2}, {"user": "agent"},
                   {"port_base": 18080}, {"container_port": None}, {"extensions": {"example-v1": {}}},
                   {"pods": {"max": 0, "disk_target": "/home/agent", "shapes": AGENTS["pods"]["shapes"]}},
                   {"pods": {"max": 1, "disk_target": "home", "shapes": AGENTS["pods"]["shapes"]}},
                   {"pods": {"max": 1, "disk_target": "/home/agent", "shapes": {}}},
                   {"pods": {"max": 1, "disk_target": "/home/agent", "shapes": {"Big": {"memory_limit_gb": 1, "disk_gb": 1, "cpu_limit": 1}}}}):
        entry = copy.deepcopy(AGENTS)
        entry.update(change)
        if entry.get("container_port") is None:
            entry.pop("container_port")
        with pytest.raises(ValueError):
            reconcile.load_apps({**CLUSTER, "apps": [entry]})
    # It starts no replicas of its own.
    assert reconcile.load_apps({**CLUSTER, "apps": [{**AGENTS, "replicas": 1}]}).apps[0].replicas == 0
    assert reconcile.replica_specs(reconcile.load_apps({**CLUSTER, "apps": [AGENTS]})) == {}
    for shape in ({"memory_limit_gb": 1, "disk_gb": 0, "cpu_limit": 1}, {"memory_limit_gb": 1, "disk_gb": 1},
                  {"memory_limit_gb": 1, "memory_gb": 2, "disk_gb": 1, "cpu_limit": 1}, {"disk_gb": 1, "cpu_limit": 1}):
        with pytest.raises((ValueError, ModelError, TypeError)):
            PodShape.load(shape)


def test_a_pod_s_revision_is_the_hash_of_its_canonical_template():
    # The vector the scheduler's side checks too.
    template = {"name": "a", "image": "x:1", "port_base": 0, "pods": {"max": 1, "disk_target": "/home/agent",
                "shapes": {"s": {"cpus": 0, "memory_limit_gb": 1, "disk_gb": 1}}}, "user": "1000:1000"}
    assert pods.canonical(template) == (b'{"image":"x:1","name":"a","pods":{"disk_target":"/home/agent","max":1,'
                                        b'"shapes":{"s":{"cpus":0,"disk_gb":1,"memory_limit_gb":1}}},"port_base":0,'
                                        b'"user":"1000:1000"}')
    assert pods.revision_of(template) == "a38905a0f2fc3c505e41f3a6d96c9c473df8413e7615eb9a458259a4c5979b88"
    # Scheduling keys are no part of what a pod runs.
    placed = {**template, "disabled": True, "priority": 5, "replicas": 0, "machine": "gpu-1"}
    assert pods.revision_of(pods.template_of(placed)) == pods.revision_of(template)


def test_a_node_isolates_and_runs_pods_only_as_its_daemon_says(monkeypatch):
    reply = {"protocol": 1, "drivers": ["docker"], "features": ["data-plane-v1"]}
    monkeypatch.setattr(shim, "daemon_call", lambda *a, **k: reply)
    config = ControlPlaneConfig(**CLUSTER, disk_budget_gb=100)
    assert not {shim.ISOLATION_CAPABILITY, shim.PODS_CAPABILITY} & set(shim.capabilities(config))
    reply["features"].append("runtime-isolation-v1")
    assert shim.ISOLATION_CAPABILITY in shim.capabilities(config)
    assert shim.PODS_CAPABILITY not in shim.capabilities(config)
    reply["features"].append("runtime-disks-v1")
    # Its disks also need their file-slot ratio set when they are created.
    assert shim.PODS_CAPABILITY not in shim.capabilities(config)
    reply["features"].append("runtime-disk-inode-ratio-v1")
    assert shim.PODS_CAPABILITY in shim.capabilities(config)
    # Without a disk budget the node takes no pods' disks.
    assert shim.PODS_CAPABILITY not in shim.capabilities(replace(config, disk_budget_gb=0))
    # The one-shot executable isolates nothing: only the persistent daemon does.
    monkeypatch.setattr(shim.subprocess, "run", lambda *a, **k: Mock(stdout=shim.json.dumps(reply)))
    assert not {shim.ISOLATION_CAPABILITY, shim.PODS_CAPABILITY} & set(shim.capabilities(replace(config, shim_daemon=False)))


def test_the_disk_helper_reaches_the_daemon_and_needs_it(tmp_path):
    config = ControlPlaneConfig(**CLUSTER, shim_disk_helper="/usr/local/sbin/trusted-shim-disk")
    assert shim.daemon_options(config)["disks"] == {"helper": "/usr/local/sbin/trusted-shim-disk"}
    assert "disks" not in shim.daemon_options(ControlPlaneConfig(**CLUSTER))
    for bad in ({"shim_disk_helper": "trusted-shim-disk"}, {"shim_daemon": False, "shim_disk_helper": "/usr/sbin/x"},
                {"reserved_memory_gb": -1}, {"disk_budget_gb": -1}):
        with pytest.raises(ModelError):
            ControlPlaneConfig(**{**CLUSTER, **bad})
