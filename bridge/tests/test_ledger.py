"""The node ledger: what the machine has, what each workload claims of it, and its files."""
import json
import logging
from unittest.mock import Mock

import pytest

from fleet_bridge import ledger, shim
from fleet_bridge.ledger import Capacity, Claim, Ledger, Need, NoRoom, disk_image_bytes
from fleet_bridge.model import ControlPlaneConfig

GiB = 2**30
CAPACITY = Capacity(cpus=8, gpus=("0", "1", "2", "3"), memory_bytes=64 * GiB, disk_bytes=100 * GiB)


def book(tmp_path, busy=frozenset()):
    return Ledger(tmp_path / "claims", CAPACITY, busy=lambda: set(busy))


def test_capacity_is_the_machine_or_what_apps_yaml_names_less_the_memory_reserve(monkeypatch):
    monkeypatch.setattr(ledger, "_meminfo_total", lambda: 925 * GiB)
    monkeypatch.setattr(ledger, "detect_gpus", lambda: ("0", "1", "2"))
    monkeypatch.setattr(ledger.os, "cpu_count", lambda: 124)
    detected = Capacity.detect(ControlPlaneConfig())
    # 4 GiB stay for the host by default; no disk budget means no members' disks.
    assert detected == Capacity(cpus=124, gpus=("0", "1", "2"), memory_bytes=921 * GiB, disk_bytes=0)
    named = Capacity.detect(ControlPlaneConfig(node_cpus=48, node_gpus=["2"], reserved_memory_gb=25, disk_budget_gb=500))
    assert named == Capacity(cpus=48, gpus=("2",), memory_bytes=900 * GiB, disk_bytes=500 * GiB)
    assert named.totals().gpus == 1


def test_gpus_are_read_from_nvidia_smi_and_a_machine_without_it_has_none(monkeypatch):
    run = Mock(return_value=Mock(returncode=0, stdout="0\n1\n"))
    monkeypatch.setattr(ledger.subprocess, "run", run)
    assert ledger.detect_gpus() == ("0", "1")
    assert run.call_args.args[0] == ["nvidia-smi", "--query-gpu=index", "--format=csv,noheader,nounits"]
    answers = {"--query-gpu=index,uuid": "0, GPU-a\n1, GPU-b\n", "--query-compute-apps=gpu_uuid": "GPU-b\nGPU-x\n"}
    monkeypatch.setattr(ledger.subprocess, "run", lambda argv, **k: Mock(returncode=0, stdout=answers[argv[1]]))
    assert ledger.busy_gpus() == {"1"}
    monkeypatch.setattr(ledger.subprocess, "run", Mock(side_effect=FileNotFoundError(2, "nvidia-smi")))
    assert ledger.detect_gpus() == () and ledger.busy_gpus() == set()


def test_a_claim_names_concrete_gpus_and_counts_against_what_is_free(tmp_path):
    claims = book(tmp_path)
    first = claims.claim("app:web-0", Need(cpus=2, gpus=2, memory_bytes=8 * GiB))
    second = claims.claim("job:train", Need(cpus=1, gpus=1))
    assert (first.gpus, second.gpus) == (["0", "1"], ["2"])
    assert claims.free() == ledger.Totals(cpus=5, gpus=1, memory_bytes=56 * GiB, disk_bytes=100 * GiB)
    # A replayed bind gets back the claim it made, with the same devices.
    assert claims.claim("app:web-0", Need(cpus=2, gpus=2, memory_bytes=8 * GiB)) == first
    # Another share needs the one it has released first, unless it replaces it.
    with pytest.raises(ValueError, match="holds another share"):
        claims.claim("app:web-0", Need(cpus=3, gpus=2, memory_bytes=8 * GiB))
    claims.release("app:web-0")
    assert claims.get("app:web-0") is None and claims.claim("job:next", Need(gpus=3)).gpus == ["0", "1", "3"]


def test_a_node_without_room_refuses_and_says_what_is_short(tmp_path):
    claims = book(tmp_path)
    claims.claim("app:big", Need(cpus=7, memory_bytes=60 * GiB, disk_bytes=99 * GiB))
    with pytest.raises(NoRoom) as refused:
        claims.claim("app:more", Need(cpus=2, gpus=5, memory_bytes=8 * GiB, disk_bytes=2 * GiB))
    message = str(refused.value)
    assert message.startswith("no room: ") and "cpus: 1 free, needs 2" in message and "gpus: 4 free, needs 5" in message
    assert "memory GiB: 4 free, needs 8" in message and "disk GiB: 1 free, needs 2" in message
    assert claims.get("app:more") is None
    # What a holder asks nothing of is never short: a member's run takes no disk.
    claims.claim("member:a@k", Need(cpus=1))


def test_gpus_something_else_computes_on_are_not_handed_out(tmp_path):
    claims = book(tmp_path, busy={"0", "2"})
    assert claims.claim("job:a", Need(gpus=2)).gpus == ["1", "3"]
    with pytest.raises(NoRoom, match=r"gpus: 0 free, needs 1 \(GPU 0,2 in use by processes Fleet didn't start\)"):
        claims.claim("job:b", Need(gpus=1))
    # A GPU a claim holds is the ledger's, whatever runs on it.
    claims = book(tmp_path / "other", busy={"0"})
    held = claims.claim("job:a", Need(gpus=1))
    claims.busy = lambda: {"0", "1"}
    assert held.gpus == ["1"] and claims.claim("job:b", Need(gpus=2)).gpus == ["2", "3"]


def test_a_replacing_claim_counts_without_the_share_it_replaces(tmp_path):
    claims = book(tmp_path)
    claims.claim("disk:agents@a", Need(disk_bytes=60 * GiB))
    # Growing past what the rest leaves is refused; within it, the new share replaces the old.
    with pytest.raises(NoRoom):
        claims.claim("disk:agents@a", Need(disk_bytes=101 * GiB), replace=True)
    assert claims.get("disk:agents@a").disk_bytes == 60 * GiB
    assert claims.claim("disk:agents@a", Need(disk_bytes=90 * GiB), replace=True).disk_bytes == 90 * GiB
    assert claims.free().disk_bytes == 10 * GiB


def test_claims_are_files_a_restarted_bridge_reads_back(tmp_path):
    claims = book(tmp_path)
    made = claims.claim("member:agents@a", Need(cpus=0.5, memory_bytes=GiB))
    files = list((tmp_path / "claims").glob("*.json"))
    assert len(files) == 1 and json.loads(files[0].read_text())["holder"] == "member:agents@a"
    again = book(tmp_path)
    assert again.get("member:agents@a") == made and [c.holder for c in again.claims()] == ["member:agents@a"]
    assert again.free().cpus == 7.5
    again.release("member:agents@a")
    assert list((tmp_path / "claims").glob("*.json")) == []
    # Releasing what is not held does nothing.
    again.release("member:agents@a")


def test_adopting_records_what_runs_without_checking_and_keeps_an_existing_claim(tmp_path, caplog):
    claims = book(tmp_path)
    claims.claim("app:web-0", Need(cpus=6))
    running = Claim(holder="app:old-0", cpus=4, gpus=["1"])
    with caplog.at_level(logging.WARNING):
        assert claims.adopt(running) == running
    assert "ledger overbooked after adopting app:old-0" in caplog.text
    assert claims.free().cpus == -2
    # The claim a holder has wins over what it would adopt.
    assert claims.adopt(Claim(holder="app:web-0", cpus=1)).cpus == 6


def test_a_disk_counts_its_whole_image():
    # ext4's inodes and journal: 8 % more, rounded up to a MiB, and 64 MiB beside.
    assert disk_image_bytes(5) == (5530 + 64) * 2**20
    assert disk_image_bytes(1) == (1106 + 64) * 2**20
    assert disk_image_bytes(0.5) % 2**20 == 0 and disk_image_bytes(0.5) > 0.5 * 1.08 * GiB


def test_a_container_s_gpus_are_read_from_docker(monkeypatch):
    run = Mock(return_value=Mock(returncode=0, stdout='[{"Driver":"nvidia","DeviceIDs":["5","3"]}]'))
    monkeypatch.setattr(shim.subprocess, "run", run)
    name = "trusted-shim-" + "a" * 64
    assert shim.container_gpus(name) == ["3", "5"]
    assert run.call_args.args[0][-2:] == ["--", name]
    run.return_value = Mock(returncode=0, stdout="null")
    assert shim.container_gpus(name) == []
    run.return_value = Mock(returncode=1, stdout="")
    assert shim.container_gpus(name) is None
    # Only the shim's own containers are asked about.
    run.reset_mock()
    assert shim.container_gpus("../other") is None and not run.called
