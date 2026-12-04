"""Members of member-mode apps on this node: their records, the revisions they run, and
what each start launches.

A member is keyed by its app's entry and its key. Its record holds what the scheduler
last set (revision, environment, shape, desired state; labels are the scheduler's) and what the node saw
(generation, state, error, last exit). Each start is a new generation of an allocation in
the node's RuntimeBook under the member's replica name, `<app>@<key>`, whose execution's
allocation id is the key; a stop cleans that generation up. Its disk outlives its
generations: the ledger holds the disk from the member's first start to its deletion,
and its run's CPUs and memory while it runs.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

from .ledger import disk_image_bytes
from .model import AppReplicaSpec, AppSpec, ControlPlaneConfig, MemberShape, ModelError, Record

KEY = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
ENTRY = re.compile(r"[A-Za-z0-9_.-]{1,63}")
# Report rows: those changed this recently; every row in one report of this many.
CHANGED_WINDOW_S = 60
FULL_LISTING_EVERY = 10
# The entry keys a revision leaves out: they place or schedule the app, not what a member runs.
UNREVISED = ("disabled", "priority", "replicas", "machine")


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def revision_of(template: dict[str, Any]) -> str:
    """A template's revision: the SHA-256 of its canonical JSON."""
    return hashlib.sha256(canonical(template)).hexdigest()


def template_of(entry: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in entry.items() if k not in UNREVISED}


@dataclass(kw_only=True)
class Member(Record):
    app: str
    key: str
    revision: str
    shape: MemberShape
    env: dict[str, str] = field(default_factory=dict)
    # running or stopped: what the scheduler last asked for.
    desired: str = "stopped"
    # What the node saw last: its state, why it failed, how its container last exited.
    state: str = "stopped"
    generation: int = 0
    error: str | None = None
    exit: dict[str, Any] | None = None
    # The names of the variables its current generation got once.
    env_once_keys: list[str] = field(default_factory=list)
    updated_at: float = 0

    def __post_init__(self) -> None:
        if not ENTRY.fullmatch(self.app) or not KEY.fullmatch(self.key) or not re.fullmatch(r"[0-9a-f]{64}", self.revision):
            raise ModelError("a member has an app entry name, a key ([a-z0-9][a-z0-9-]{0,62}) and a revision")
        if self.desired not in ("running", "stopped"):
            raise ModelError("a member's desired state is running or stopped")

    @property
    def name(self) -> str:
        """Its replica name: the RuntimeBook record, the node log and the ledger's holders."""
        return f"{self.app}@{self.key}"

    @property
    def run_holder(self) -> str:
        return f"member:{self.name}"

    @property
    def disk_holder(self) -> str:
        return f"disk:{self.name}"

    def row(self) -> dict[str, Any]:
        """Its report row."""
        return {"app": self.app, "key": self.key, "state": self.state, "revision": self.revision,
                "generation": self.generation, **({"error": self.error} if self.error else {}),
                **({"exit": self.exit} if self.exit else {}), "env_once_keys": self.env_once_keys,
                "updated_at": self.updated_at}

    def observe(self, state: str, *, error: str | None = None, exit: dict[str, Any] | None = None) -> bool:
        """Records what the node sees; whether it changed."""
        exit = exit if exit is not None else self.exit
        if (state, error, exit) == (self.state, self.error, self.exit):
            return False
        self.state, self.error, self.exit, self.updated_at = state, error, exit, time.time()
        return True


def launch_spec(member: Member, template: dict[str, Any], cluster: ControlPlaneConfig,
                env_once: dict[str, str] | None = None) -> AppReplicaSpec:
    """What a start of `member` runs: its revision's template with the member's own
    environment and shape, and its disk."""
    shape = member.shape
    entry = {**template, "name": member.app, "replicas": 0, "gpus": 0,
             "env": {**template.get("env", {}), **member.env, **(env_once or {})},
             "cpus": shape.cpus, "cpu_limit": shape.cpu_limit, "memory_gb": shape.memory_gb,
             "memory_limit_gb": shape.memory_limit_gb}
    app = AppSpec.load(entry)
    if app.members is None:
        raise ValueError(f"{member.app}: its revision {member.revision[:12]} is not a member-mode app")
    # The binding hash covers what makes a generation: an allocation that differs is cleaned first.
    config = {"member": member.key, "revision": member.revision, "env": member.env, "shape": shape.dump(),
              "env_once": sorted(env_once or {}), "shim_binary": cluster.shim_binary, "shim_state_dir": cluster.shim_state_dir}
    return AppReplicaSpec(name=member.name, index=0, app=app, cluster=cluster, config=config,
                          member=member.key, disk_bytes=disk_image_bytes(shape.disk_gb, shape.inode_ratio))


class Members:
    """The member records and revisions under `root`."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.revisions = root / ".revisions"
        self.revisions.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.lock = threading.Lock()
        # Deleted members, by name, with when: report rows for the changed window.
        self.deleted: dict[str, Member] = {}

    def _path(self, app: str, key: str) -> Path:
        if not ENTRY.fullmatch(app) or not KEY.fullmatch(key):
            raise ValueError(f"invalid member {app}/{key}")
        return self.root / app / f"{key}.json"

    def read(self, app: str, key: str) -> Member | None:
        try:
            return Member.read(str(self._path(app, key)))
        except FileNotFoundError:
            return None

    def write(self, member: Member) -> None:
        path = self._path(member.app, member.key)
        path.parent.mkdir(exist_ok=True, mode=0o700)
        _atomic(path, member.dump())

    def delete(self, member: Member) -> None:
        self._path(member.app, member.key).unlink(missing_ok=True)
        member.observe("deleted")
        with self.lock:
            self.deleted[member.name] = member

    def all(self, app: str | None = None) -> Iterator[Member]:
        for directory in sorted(self.root.iterdir()) if self.root.is_dir() else []:
            if directory.name.startswith(".") or not directory.is_dir() or app is not None and directory.name != app:
                continue
            for path in sorted(directory.glob("*.json")):
                try:
                    yield Member.read(str(path))
                except FileNotFoundError:
                    continue

    def put_revision(self, revision: str, template: dict[str, Any]) -> None:
        """Keeps `template` as `revision`, which must be its hash."""
        if revision_of(template) != revision:
            raise ValueError("the revision does not match its template")
        path = self.revisions / f"{revision}.json"
        if not path.exists():
            _atomic(path, template)

    def template(self, revision: str) -> dict[str, Any]:
        if not re.fullmatch(r"[0-9a-f]{64}", revision):
            raise ValueError("invalid revision")
        with open(self.revisions / f"{revision}.json") as file:
            template: dict[str, Any] = json.load(file)
        return template

    def drop_unpinned(self) -> None:
        """Deletes the revisions no member pins."""
        pinned = {m.revision for m in self.all()}
        for path in self.revisions.glob("*.json"):
            if path.stem not in pinned:
                path.unlink(missing_ok=True)

    def rows(self, members: list[Member], *, full: bool, now: float) -> list[dict[str, Any]]:
        """The report's rows: every member's with `full`, else those changed in the window;
        and deleted members' in the window after their deletion."""
        with self.lock:
            self.deleted = {n: m for n, m in self.deleted.items() if now - m.updated_at < CHANGED_WINDOW_S}
            deleted = list(self.deleted.values())
        return [m.row() for m in members if full or now - m.updated_at < CHANGED_WINDOW_S] + [m.row() for m in deleted]

    def remove_app(self, app: str) -> None:
        """Forgets an app's member records, once its members are deleted."""
        shutil.rmtree(self._path(app, "x").parent, ignore_errors=True)


def _atomic(path: Path, value: Any) -> None:
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, suffix=".tmp") as file:
        json.dump(value, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(file.name, path)


def changed(member: Member, revision: str, env: dict[str, str], shape: MemberShape, env_once: dict[str, str]) -> bool:
    """Whether a start asks for another generation than the member's current one."""
    return bool(env_once) or (member.revision, member.env, member.shape) != (revision, env, shape)

