"""The node's resource ledger: what this machine has, and what each workload holds of it.

Every workload Fleet runs here claims its share before it starts: an app replica, a
batch job, a member's run, a member's disk. A claim is a file named for its holder,
written before the launch and removed only once the holder's container is confirmed
gone, so the ledger is its directory and nothing else: a restart rebuilds it by
reading the files. A claim names concrete GPU ids, so a launch is replayed with the
devices it started with.
"""
from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import logging
import math
import os
import subprocess
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterator

from .model import ControlPlaneConfig, Record

log = logging.getLogger(__name__)


@dataclass(kw_only=True)
class Claim(Record):
    """What one holder holds: CPUs, GPU ids, memory and disk bytes."""

    holder: str
    cpus: float = 0
    gpus: list[str] = field(default_factory=list)
    memory_bytes: int = 0
    disk_bytes: int = 0


@dataclass(frozen=True)
class Need:
    """What a holder asks for: like a claim, with a GPU count instead of ids."""

    cpus: float = 0
    gpus: int = 0
    memory_bytes: int = 0
    disk_bytes: int = 0


@dataclass(frozen=True)
class Totals:
    cpus: float
    gpus: int
    memory_bytes: int
    disk_bytes: int


@dataclass(frozen=True)
class Capacity:
    """What the ledger hands out: the machine's CPUs and GPUs, or those apps.yaml
    names; its memory less a reserve; and the disk budget for members' disks."""

    cpus: float
    gpus: tuple[str, ...]
    memory_bytes: int
    disk_bytes: int

    @classmethod
    def detect(cls, config: ControlPlaneConfig) -> Capacity:
        memory = _meminfo_total() - round(config.reserved_memory_gb * 2**30)
        return cls(cpus=config.node_cpus if config.node_cpus is not None else float(os.cpu_count() or 1),
                   gpus=tuple(config.node_gpus) if config.node_gpus is not None else detect_gpus(),
                   memory_bytes=max(0, memory), disk_bytes=round(config.disk_budget_gb * 2**30))

    def totals(self) -> Totals:
        return Totals(cpus=self.cpus, gpus=len(self.gpus), memory_bytes=self.memory_bytes, disk_bytes=self.disk_bytes)


def _meminfo_total() -> int:
    with open("/proc/meminfo") as meminfo:
        for line in meminfo:
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    raise RuntimeError("/proc/meminfo has no MemTotal")


def _nvidia_smi(*query: str) -> list[list[str]]:
    """nvidia-smi's CSV rows for `query`; none on a machine without it."""
    try:
        result = subprocess.run(["nvidia-smi", *query, "--format=csv,noheader,nounits"],
                                capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return []
    if result.returncode != 0:
        return []
    return [[cell.strip() for cell in line.split(",")] for line in result.stdout.splitlines() if line.strip()]


def detect_gpus() -> tuple[str, ...]:
    return tuple(row[0] for row in _nvidia_smi("--query-gpu=index"))


def busy_gpus() -> set[str]:
    """The GPUs, by index, that some process is computing on."""
    index = {row[1]: row[0] for row in _nvidia_smi("--query-gpu=index,uuid") if len(row) == 2}
    return {index[row[0]] for row in _nvidia_smi("--query-compute-apps=gpu_uuid") if row and row[0] in index}


class NoRoom(RuntimeError):
    """The node can't hold a claim; the message says what is short."""


# ext4's metadata in a disk image: a 256-byte inode per `bytes_per_inode` (6.25% at
# 4 KiB, 3.125% at 8 KiB), and the journal.
INODE_BYTES = 256
JOURNAL_OVERHEAD = 0.0175
DISK_SLACK_BYTES = 64 * 2**20


def disk_image_bytes(disk_gb: float, bytes_per_inode: int) -> int:
    """The image a disk of `disk_gb` usable GiB, with a file slot per `bytes_per_inode`,
    needs: what the ledger counts for it."""
    mib = 2**20
    overhead = 1 + INODE_BYTES / bytes_per_inode + JOURNAL_OVERHEAD
    return math.ceil(disk_gb * 2**30 * overhead / mib) * mib + DISK_SLACK_BYTES


class Ledger:
    def __init__(self, root: Path, capacity: Capacity, *, busy: Callable[[], set[str]] = busy_gpus) -> None:
        self.root, self.capacity, self.busy = root, capacity, busy
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = threading.Lock()

    def _path(self, holder: str) -> Path:
        return self.root / (hashlib.sha256(holder.encode()).hexdigest() + ".json")

    def claims(self) -> Iterator[Claim]:
        for path in self.root.glob("*.json"):
            try:
                yield Claim.read(str(path))
            except FileNotFoundError:
                continue  # released meanwhile

    def get(self, holder: str) -> Claim | None:
        try:
            return Claim.read(str(self._path(holder)))
        except FileNotFoundError:
            return None

    def free(self, claims: list[Claim] | None = None) -> Totals:
        """What the capacity leaves beside `claims`, all of them by default."""
        claims = list(self.claims()) if claims is None else claims
        total = self.capacity.totals()
        return Totals(cpus=total.cpus - sum(c.cpus for c in claims), gpus=total.gpus - sum(len(c.gpus) for c in claims),
                      memory_bytes=total.memory_bytes - sum(c.memory_bytes for c in claims),
                      disk_bytes=total.disk_bytes - sum(c.disk_bytes for c in claims))

    def foreign_gpus(self) -> int:
        """How many unclaimed GPUs compute for a process the ledger didn't start."""
        taken = {g for c in self.claims() for g in c.gpus}
        return len(self.busy() & {g for g in self.capacity.gpus if g not in taken})

    def claim(self, holder: str, need: Need, *, replace: bool = False) -> Claim:
        """The holder's claim, made now if it has none. A holder that has one gets it back
        unchanged, so a replayed bind keeps its GPUs; one that asks for another share gets
        it with `replace`, in place of the one it has, and is refused without. Raises
        NoRoom when the node can't hold it."""
        with self._locked():
            if (existing := self.get(holder)) is not None:
                if (existing.cpus, len(existing.gpus), existing.memory_bytes, existing.disk_bytes) == (
                        need.cpus, need.gpus, need.memory_bytes, need.disk_bytes):
                    return existing
                if not replace:
                    raise ValueError(f"{holder} holds another share; release it first")
            claims = [c for c in self.claims() if c.holder != holder]
            free = self.free(claims)
            short = [f"{name}: {have:g} free, needs {want:g}" for name, have, want in (
                ("cpus", free.cpus, need.cpus),
                ("memory GiB", free.memory_bytes / 2**30, need.memory_bytes / 2**30),
                ("disk GiB", free.disk_bytes / 2**30, need.disk_bytes / 2**30)) if want > 0 and have + 1e-9 < want]
            gpus: list[str] = []
            if need.gpus:
                taken = {g for c in claims for g in c.gpus}
                unclaimed = [g for g in self.capacity.gpus if g not in taken]
                # A GPU that something the ledger didn't start computes on isn't handed out.
                foreign = self.busy() & set(unclaimed)
                usable = [g for g in unclaimed if g not in foreign]
                if len(usable) < need.gpus:
                    short.append(f"gpus: {len(usable)} free, needs {need.gpus}"
                                 + (f" (GPU {','.join(sorted(foreign))} in use by processes Fleet didn't start)" if foreign else ""))
                gpus = usable[:need.gpus]
            if short:
                raise NoRoom("no room: " + "; ".join(short))
            claim = Claim(holder=holder, cpus=need.cpus, gpus=gpus, memory_bytes=need.memory_bytes, disk_bytes=need.disk_bytes)
            self._write(claim)
            return claim

    def adopt(self, claim: Claim) -> Claim:
        """Records what a workload already running holds, unless its holder has a claim.
        Nothing is checked: it runs either way. An overbooked node is logged."""
        with self._locked():
            if (existing := self.get(claim.holder)) is not None:
                return existing
            self._write(claim)
        free = self.free()
        if free.cpus < 0 or free.gpus < 0 or free.memory_bytes < 0 or free.disk_bytes < 0:
            log.warning("ledger overbooked after adopting %s: %s", claim.holder, free)
        return claim

    def release(self, holder: str) -> None:
        with self._locked():
            self._path(holder).unlink(missing_ok=True)
            _sync_dir(self.root)

    def _write(self, claim: Claim) -> None:
        with tempfile.NamedTemporaryFile("w", dir=self.root, delete=False, suffix=".tmp") as file:
            json.dump(claim.dump(), file)
            file.flush()
            os.fsync(file.fileno())
        os.replace(file.name, self._path(claim.holder))
        _sync_dir(self.root)

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        """One change at a time, across threads and processes."""
        with self.lock, open(self.root / ".lock", "a") as file:
            fcntl.flock(file, fcntl.LOCK_EX)
            yield


def _sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
