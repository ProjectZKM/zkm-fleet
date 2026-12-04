"""Local app entries, their replicas, what the ledger holds for them, and their supervision."""
import socket
import threading
from unittest.mock import Mock
import pytest
from fleet_bridge import reconcile, shim
from fleet_bridge.ledger import Need
from fleet_bridge.model import RuntimeSelection

SHIM = {"shim_binary": "/opt/trusted-shim-runtime", "shim_state_dir": "/var/lib/trusted-shim"}
DOCKER = {"executor": "shim", "driver": "docker"}
WEB = {"name": "web", "kind": "app", "runtime": DOCKER, "image": "web:latest", "port_base": 8080, "gpus": 0, "cpus": 2}
PROVER = {"kind": "ziren-gpu", "runtime": DOCKER, "image": "prover:latest", "port_base": 0, "container_port": 8080}


def load(*apps):
    return reconcile.load_apps({**SHIM, "apps": list(apps)})


def test_an_entry_selects_its_runtime():
    with pytest.raises(ValueError, match=r"web: an app entry selects its runtime, e\.g\. runtime: \{executor: shim, driver: docker\}"):
        reconcile.load_apps({"apps": [{"name": "web", "kind": "app"}]})
    for runtime in ({"executor": "legacy"}, {"executor": "shim"}, {"executor": "shim", "driver": "podman"}):
        with pytest.raises(ValueError):
            load({**WEB, "runtime": runtime})
    for driver in ("docker", "openshell", "tee", "tee-simulation"):
        assert RuntimeSelection.load({"executor": "shim", "driver": driver}, strict=True).driver == driver


@pytest.mark.parametrize("gpus", [0, 2])
def test_a_replica_claims_the_gpus_its_entry_asks_for(gpus):
    spec = reconcile.replica_specs(load({**WEB, "gpus": gpus}))["web-0"]
    assert reconcile.need(spec) == Need(cpus=2, gpus=gpus)


def test_a_replica_claims_its_memory_limit_or_else_its_memory():
    assert reconcile.need(reconcile.replica_specs(load({**WEB, "memory_gb": 1}))["web-0"]).memory_bytes == 2**30
    capped = reconcile.replica_specs(load({**WEB, "memory_gb": 1, "memory_limit_gb": 3}))["web-0"]
    assert reconcile.need(capped).memory_bytes == 3 * 2**30
    # A node that overcommits memory counts what is asked for, not the limit.
    assert reconcile.need(capped, overcommit=True).memory_bytes == 2**30


def test_an_app_anchored_to_another_machine_is_refused_here():
    reconcile.check_anchor(load({**WEB, "machine": socket.gethostname()}).apps[0])
    with pytest.raises(ValueError, match="anchored to machine elsewhere"):
        reconcile.check_anchor(load({**WEB, "machine": "elsewhere"}).apps[0])


def test_gpu_provers_must_be_bound_to_one_app():
    with pytest.raises(ValueError, match="proves one program"):
        load({**PROVER, "name": "shared-gpu"})
    with pytest.raises(ValueError, match="full ELF SHA-256"):
        load({**PROVER, "name": "short", "elf_id": "abc"})
    with pytest.raises(ValueError, match="must be a name"):
        load({**PROVER, "name": "old", "app": "eth/" + "a" * 64, "elf_id": "a" * 64})
    with pytest.raises(ValueError, match="is its own app"):
        load({**WEB, "name": "wrong-kind", "app": "eth"})
    with pytest.raises(ValueError, match="only a Ziren prover"):
        load({**WEB, "elf_id": "a" * 64})
    assert load(WEB).apps[0].app == "web"
    prover = load({**PROVER, "name": "eth-gpu", "app": "eth", "elf_id": "A" * 64}).apps[0]
    assert (prover.app, prover.elf_id) == ("eth", "a" * 64)


def test_proof_replicas_each_reserve_their_own_cards():
    specs = reconcile.replica_specs(load({**PROVER, "name": "eth", "namespace": "a" * 32, "app": "eth",
        "elf_id": "b" * 64, "proof_storage_root": "/srv/eth", "replicas": 2, "gpus": 2}))
    assert list(specs) == ["eth-0", "eth-1"]
    for spec in specs.values():
        assert spec.app.proof_storage_root == "/srv/eth"
        assert reconcile.need(spec).gpus == 2


class FakeReplica(shim.Replica):
    """A replica whose probes answer from `healths` (the last repeats)."""

    def __init__(self, spec, healths, launch=None):
        super().__init__(spec)
        self.healths, self.launches, self.closed = list(healths), 0, False
        self.launch_error = launch

    def launch(self):
        self.launches += 1
        if self.launch_error is not None:
            raise self.launch_error

    def probe(self):
        fields = self.healths.pop(0) if len(self.healths) > 1 else self.healths[0]
        return self.health(**fields)

    def close(self):
        self.closed = True


def web():
    return reconcile.replica_specs(load(WEB))["web-0"]


def test_a_start_steps_a_replica_until_it_is_ready_and_keeps_its_last_health(monkeypatch):
    monkeypatch.setattr(reconcile.time, "sleep", lambda seconds: None)
    supervisor = reconcile.Supervisor()
    replica = FakeReplica(web(), [{"ready": False}, {"ready": False}, {"ready": True}])
    assert supervisor.start(replica, wait=60).is_ready
    assert replica.launches == 1 and supervisor.names() == {"web-0"} and supervisor.running("web-0") is replica
    assert supervisor.health("web-0").is_ready
    # One replica per name: a second registration is refused.
    with pytest.raises(ValueError, match="already supervised"):
        supervisor.watch(FakeReplica(web(), [{"ready": True}]))


def test_a_start_that_does_not_become_ready_raises_and_stays_supervised(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(reconcile.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(reconcile.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    supervisor = reconcile.Supervisor()
    replica = FakeReplica(web(), [{}], launch=RuntimeError("shim unavailable"))
    with pytest.raises(RuntimeError, match="web-0 did not become healthy: shim unavailable; allocation retained"):
        supervisor.start(replica, wait=10)
    # A failed launch is tried again at each step, and the supervisor keeps it for its next tick.
    assert replica.launches > 1 and not replica.launched and supervisor.names() == {"web-0"}
    assert supervisor.health("web-0").error == "shim unavailable"


def test_a_refused_start_returns_at_once_with_the_reason():
    supervisor = reconcile.Supervisor()
    replica = FakeReplica(web(), [{}], launch=shim.ShimRejected("invalid runtime or trust contract"))
    health = supervisor.start(replica, wait=600)
    assert "invalid runtime" in health.fatal and replica.launches == 1
    supervisor.tick()
    supervisor.pool.shutdown(wait=True)
    assert replica.launches == 1 and "invalid runtime" in supervisor.health("web-0").fatal


def test_a_native_start_is_done_once_its_allocation_is_reserved(monkeypatch):
    native = reconcile.replica_specs(reconcile.load_apps({**SHIM, "shim_daemon": True,
        "shim_openshell": {"socket": "/run/openshell.sock", "admission_policy": "approved", "ledger_endpoint": "http://127.0.0.1:8905"},
        "apps": [{"name": "web", "kind": "app", "cpus": 1, "memory_gb": 0.125, "gpus": 0, "image": "web:1",
                  "runtime": {"executor": "shim", "driver": "openshell"}}]}))["web-0"]
    calls = []
    monkeypatch.setattr(shim, "invoke", lambda *a, **k: calls.append(a[3]["operation"]) or {"phase": "reserved"})
    health = reconcile.Supervisor().start(shim.ProvisionedReplica(native), wait=600)
    # Its compute and readiness are its owner's to bring about: the start does not wait for them.
    assert health.allocation_reserved and not health.is_ready and calls == ["allocate", "inspect"]


def test_ticks_step_each_replica_once_at_a_time_and_a_stop_waits_out_a_step_in_flight():
    supervisor = reconcile.Supervisor(workers=4)
    entered, release = threading.Event(), threading.Event()

    class Slow(FakeReplica):
        def probe(self):
            entered.set()
            release.wait(10)
            return super().probe()
    slow = Slow(web(), [{"ready": True}])
    supervisor.watch(slow)
    assert supervisor.health("web-0") is None
    supervisor.tick()
    assert entered.wait(10)
    # Still stepping: another tick starts no second step of it.
    supervisor.tick()
    order = []
    stopped = threading.Thread(target=supervisor.stop, args=("web-0", lambda: order.append(("cleanup", slow.closed))))
    stopped.start()
    stopped.join(0.2)
    assert stopped.is_alive() and order == []
    release.set()
    stopped.join(10)
    # Closed first, then cleaned; its late health is not kept.
    assert order == [("cleanup", True)] and slow.launches == 1
    assert supervisor.names() == set() and supervisor.health("web-0") is None


def test_a_stop_of_a_replica_nothing_supervises_still_cleans_it():
    cleanup = Mock()
    reconcile.Supervisor().stop("web-0", cleanup)
    cleanup.assert_called_once()
