"""Exercise fleet-ctl.sh's compose calls with stand-in docker, curl and fleetctl."""
import os
from pathlib import Path
import shlex
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[2]


def executable(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/bash\n" + body)
    path.chmod(0o755)


def status(tmp_path):
    """`fleet-ctl.sh status` on a control prefix; returns the docker command lines it ran."""
    prefix, commands, log = tmp_path / "fleet", tmp_path / "commands", tmp_path / "docker.log"
    (prefix / "deploy").mkdir(parents=True, exist_ok=True)
    (prefix / "deploy/docker-compose.yml").write_text("services: {}\n")
    (prefix / "compose.env").write_text("")
    executable(commands / "docker", f'echo "$*" >> {log}\n')
    executable(commands / "curl", "exit 1\n")
    executable(prefix / "bin/fleetctl", "exit 0\n")
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": ""}
    result = subprocess.run(["bash", str(ROOT / "deploy/fleet-ctl.sh"), "status"],
                            env=environment, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    return prefix, log.read_text().splitlines()


def test_compose_uses_the_release_file_alone(tmp_path):
    prefix, calls = status(tmp_path)
    assert calls == [f"compose --env-file {prefix}/compose.env -p zkm-fleet -f {prefix}/deploy/docker-compose.yml ps"]


def test_compose_applies_the_site_override_after_the_release_file(tmp_path):
    override = tmp_path / "fleet/deploy/docker-compose.override.yml"
    override.parent.mkdir(parents=True)
    override.write_text("services: {}\n")
    prefix, calls = status(tmp_path)
    assert calls == [f"compose --env-file {prefix}/compose.env -p zkm-fleet -f {prefix}/deploy/docker-compose.yml "
                     f"-f {override} ps"]


def test_a_failed_upgrade_leaves_no_stage_directory(tmp_path):
    prefix = tmp_path / "fleet"
    (prefix / "bin").mkdir(parents=True)
    executable(prefix / "bin/fleetctl", "exit 0\n")
    commands = tmp_path / "bin"
    executable(commands / "curl", "exit 1\n")  # the download fails
    tmpdir = tmp_path / "tmp"
    tmpdir.mkdir()
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": "", "TMPDIR": str(tmpdir)}
    result = subprocess.run(["bash", str(ROOT / "deploy/fleet-ctl.sh"), "scheduler", "upgrade", "v9.9.9"],
                            env=environment, capture_output=True, text=True, timeout=60)
    assert result.returncode != 0
    assert list(tmpdir.iterdir()) == [], "the release stage directory leaked"


def rollback(tmp_path, healthy_after, later_state="running 0", wait=None, trustee=False):
    """`fleet-ctl.sh scheduler rollback` with stand-ins: healthz answers on curl's
    `healthy_after`th call, and the scheduler's container reports "running 0" first and
    `later_state` after that. Sleeps take no time."""
    prefix, commands = tmp_path / "fleet", tmp_path / "commands"
    backup = prefix / "backup/control-20260101T000000Z"
    for name in ["fleetctl", "docker-compose.yml", "gateway.yaml.in", "compose.env"]:
        executable(backup / name, "")
    (backup / "schema_version").write_text("20\n")  # what the database still reports below
    (prefix / "deploy").mkdir(parents=True)
    if trustee:
        for parent, text in [(backup, "original AS config"), (prefix / "deploy", "new AS config")]:
            (parent / "trustee").mkdir()
            (parent / "trustee/as.json").write_text(text)
    (prefix / "bin").mkdir()
    curls, inspects = tmp_path / "curls", tmp_path / "inspects"
    executable(commands / "curl", f'n=$(($(cat {curls} 2>/dev/null || echo 0) + 1)); echo $n > {curls}\n'
                                  f'[ "$n" -ge {healthy_after} ]\n')
    executable(commands / "docker", f'case "$*" in\n'
                                    f'  *" exec -T postgres psql "*) echo 20 ;;\n'
                                    f'  *" ps -aq scheduler") echo abc123 ;;\n'
                                    f'  inspect*) n=$(($(cat {inspects} 2>/dev/null || echo 0) + 1)); echo $n > {inspects}\n'
                                    f'    if [ "$n" = 1 ]; then echo "running 0"; else echo {shlex.quote(later_state)}; fi ;;\n'
                                    f'esac\n')
    executable(commands / "sleep", "")
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": ""}
    if wait is not None:
        environment["FLEET_CTL_HEALTH_WAIT"] = str(wait)
    result = subprocess.run(["bash", str(ROOT / "deploy/fleet-ctl.sh"), "scheduler", "rollback"],
                            env=environment, capture_output=True, text=True, timeout=60)
    return result, int(curls.read_text())


@pytest.mark.parametrize("trustee", [False, True])
def test_a_scheduler_that_starts_slowly_is_waited_for(tmp_path, trustee):
    # Forty checks two seconds apart is longer than the minute the script used to wait.
    result, curls = rollback(tmp_path, healthy_after=40, trustee=trustee)
    assert result.returncode == 0, result.stderr
    assert curls == 40
    assert result.stdout.count("waiting up to 300s for the scheduler") == 1
    assert "restored" in result.stdout
    if trustee:
        assert (tmp_path / "fleet/deploy/trustee/as.json").read_text() == "original AS config"


def test_a_scheduler_that_restarts_fails_at_once(tmp_path):
    result, curls = rollback(tmp_path, healthy_after=10**6, later_state="restarting 1")
    assert result.returncode != 0
    assert "the scheduler container stopped (restarting 1)" in result.stderr
    assert curls == 1


def test_a_scheduler_that_never_answers_fails_at_the_deadline(tmp_path):
    result, curls = rollback(tmp_path, healthy_after=10**6, wait=0)
    assert result.returncode != 0
    assert "scheduler is not healthy after rollback" in result.stderr
    assert curls == 1

def node_fixture(tmp_path):
    """A node prefix with the old binaries, bridge and launch scripts, plus fakes for sudo and friends."""
    prefix = tmp_path / "node"
    (prefix / "bin").mkdir(parents=True)
    (prefix / "bridge" / "fleet_bridge").mkdir(parents=True)
    (prefix / "venv" / "bin").mkdir(parents=True)
    (prefix / "deploy").mkdir()
    (prefix / "etc").mkdir()
    (prefix / "etc/apps.yaml").write_text("apps: []\n")
    executable(prefix / "bin/fleet-node", "echo old-node\n")
    executable(prefix / "venv/bin/python", "exit 0\n")
    for name, body in [("node-start.sh", "old node-start"), ("fleet-watchdog.sh", "old watchdog"),
                       ("shim-start.sh", "old shim"), ("install-node-services.sh", "old install")]:
        (prefix / "deploy" / name).write_text(body + "\n")
    commands = tmp_path / "bin"
    executable(commands / "sudo", "exec \"$@\"\n")
    executable(commands / "systemctl", 'case "$*" in *"--property=InvocationID"*) echo 0123456789abcdef0123456789abcdef;; esac\nexit 0\n')
    executable(commands / "journalctl", 'case "$*" in *"_SYSTEMD_INVOCATION_ID=0123456789abcdef0123456789abcdef"*) echo "node connected to control plane";; *) exit 1;; esac\n')
    return prefix, commands


def test_node_upgrade_replaces_the_launch_scripts_and_rollback_restores_them(tmp_path):
    prefix, commands = node_fixture(tmp_path)
    newbin = tmp_path / "fleet-node"
    executable(newbin, "echo new-node\n")
    newbridge = tmp_path / "bridge"
    (newbridge / "fleet_bridge").mkdir(parents=True)
    (newbridge / "fleet_bridge" / "__init__.py").write_text("")
    (newbridge / "fleet_bridge" / "added.py").write_text("")
    (prefix / "bridge/fleet_bridge/dropped.py").write_text("")
    (prefix / "bridge/pyproject.toml").write_text("old")
    (newbridge / "pyproject.toml").write_text("new")
    newscripts = tmp_path / "scripts"
    newscripts.mkdir()
    for name in ["node-start.sh", "fleet-watchdog.sh", "shim-start.sh", "install-node-services.sh"]:
        (newscripts / name).write_text(f"new {name}\n")
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_CTL_ON_NODE": "1", "FLEET_NODE_SSH": ""}
    args = ["bash", str(ROOT / "deploy/fleet-ctl.sh"), "node", "upgrade", str(newbin), str(newbridge), "", str(newscripts)]
    result = subprocess.run(args, env=environment, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    for name in ["node-start.sh", "fleet-watchdog.sh", "shim-start.sh", "install-node-services.sh"]:
        assert (prefix / "deploy" / name).read_text() == f"new {name}\n"
    assert (prefix / "bin/fleet-node").read_text() == "#!/bin/bash\necho new-node\n"
    installed = lambda: sorted(p.name for p in (prefix / "bridge/fleet_bridge").glob("*.py"))
    assert "added.py" in installed() and "dropped.py" not in installed(), "the bridge is the release's, whole"
    assert (prefix / "bridge/pyproject.toml").read_text() == "new"
    backup = next((prefix / "backup").glob("node-*"))
    assert (backup / "scripts/node-start.sh").read_text() == "old node-start\n"
    result = subprocess.run(["bash", str(ROOT / "deploy/fleet-ctl.sh"), "node", "rollback"],
                            env=environment, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert (prefix / "deploy/node-start.sh").read_text() == "old node-start\n"
    assert (prefix / "deploy/fleet-watchdog.sh").read_text() == "old watchdog\n"
    assert (prefix / "deploy/shim-start.sh").read_text() == "old shim\n"
    assert (prefix / "deploy/install-node-services.sh").read_text() == "old install\n"
    assert (prefix / "bin/fleet-node").read_text() == "#!/bin/bash\necho old-node\n"
    assert "dropped.py" in installed() and "added.py" not in installed(), "and the backup's after a rollback"
    assert (prefix / "bridge/pyproject.toml").read_text() == "old"


def test_node_upgrade_and_rollback_do_not_restart_proof_endpoints(tmp_path):
    prefix, commands = node_fixture(tmp_path)
    calls = tmp_path / "systemctl.calls"
    executable(commands / "systemctl", f'echo "$*" >> {calls}\ncase "$*" in *"--property=InvocationID"*) echo 0123456789abcdef0123456789abcdef;; esac\n')
    old_proof = prefix / "bin/fleet-proof-app"
    executable(old_proof, "echo old-proof\n")
    new_proof = tmp_path / "new-proof"
    executable(new_proof, "echo new-proof\n")
    new_node = tmp_path / "new-node"
    executable(new_node, "echo new-node\n")
    new_bridge = tmp_path / "bridge"
    (new_bridge / "fleet_bridge").mkdir(parents=True)
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
        "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": ""}
    ctl = ["bash", str(ROOT / "deploy/fleet-ctl.sh"), "node"]
    subprocess.run([*ctl, "upgrade", str(new_node), str(new_bridge), str(new_proof)], env=env, check=True, capture_output=True)
    assert old_proof.read_text() == new_proof.read_text()
    subprocess.run([*ctl, "rollback"], env=env, check=True, capture_output=True)
    assert "old-proof" in old_proof.read_text()
    assert "restart" not in calls.read_text()


def test_missing_node_configuration_fails_before_stopping_agent(tmp_path):
    prefix,commands=node_fixture(tmp_path)
    (prefix/'etc/apps.yaml').unlink()
    candidate=tmp_path/'candidate';executable(candidate,'exit 0\n')
    calls=tmp_path/'systemctl.calls'
    executable(commands/'systemctl',f'echo "$*" >> {calls}\n')
    env={**os.environ,'PATH':f'{commands}:{os.environ["PATH"]}','FLEET_PREFIX':str(prefix),
        'FLEET_CTL_ENV':str(tmp_path/'none.env'),'FLEET_NODE_SSH':''}
    result=subprocess.run(['bash',str(ROOT/'deploy/fleet-ctl.sh'),'node','upgrade',str(candidate),str(prefix/'bridge')],
        env=env,capture_output=True,text=True,timeout=10)
    assert result.returncode!=0 and 'cannot locate apps.yaml' in result.stderr
    assert not calls.exists() or 'stop ' not in calls.read_text()


def test_rollback_restores_proof_binary_even_if_agent_cannot_reconnect(tmp_path):
    prefix,commands=node_fixture(tmp_path)
    backup=prefix/'backup/node-20260101T000000Z';backup.mkdir(parents=True)
    executable(backup/'fleet-node','echo restored-node\n')
    executable(backup/'fleet-proof-app','echo restored-proof\n')
    (backup/'bridge/fleet_bridge').mkdir(parents=True)
    executable(prefix/'bin/fleet-proof-app','echo upgraded-proof\n')
    executable(commands/'journalctl','exit 1\n')
    executable(commands/'sleep','exit 0\n')
    env={**os.environ,'PATH':f'{commands}:{os.environ["PATH"]}','FLEET_PREFIX':str(prefix),
        'FLEET_CTL_ENV':str(tmp_path/'none.env'),'FLEET_NODE_SSH':'','FLEET_ETC':str(prefix/'etc')}
    # Explicit FLEET_ETC must win even when watchdog.env omits that variable.
    (prefix/'etc/watchdog.env').write_text('FLEET_HOME=/unused\n')
    result=subprocess.run(['bash',str(ROOT/'deploy/fleet-ctl.sh'),'node','rollback'],
        env=env,capture_output=True,text=True,timeout=10)
    assert result.returncode!=0 and 'restored node did not reconnect' in result.stderr
    assert 'restored-proof' in (prefix/'bin/fleet-proof-app').read_text()
    assert 'restored-node' in (prefix/'bin/fleet-node').read_text()


def checked_node(tmp_path, bridge="stub"):
    """node_fixture with a working venv python and a candidate bridge: the real one, or a stand-in
    whose load_apps accepts any mapping."""
    import shutil, sys
    prefix, commands = node_fixture(tmp_path)
    executable(prefix / "venv/bin/python", f'exec {sys.executable} "$@"\n')
    candidate = tmp_path / "candidate"
    if bridge == "real":
        shutil.copytree(ROOT / "bridge/fleet_bridge", candidate / "fleet_bridge")
    else:
        (candidate / "fleet_bridge").mkdir(parents=True)
        for name in ("__init__.py", "node.py"):
            (candidate / "fleet_bridge" / name).write_text("")
        (candidate / "fleet_bridge/reconcile.py").write_text(
            "def load_apps(data, *, validate_launch=True):\n"
            "    assert validate_launch is False and isinstance(data, dict)\n")
    newbin = tmp_path / "release/bin/fleet-node"
    executable(newbin, "echo new-node\n")
    calls = tmp_path / "systemctl.calls"
    executable(commands / "systemctl", f'echo "$*" >> {calls}\n'
               'case "$*" in *"--property=InvocationID"*) echo 0123456789abcdef0123456789abcdef;; esac\n')
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
           "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": "", "FLEET_ETC": str(prefix / "etc")}
    return prefix, commands, candidate, newbin, calls, env


def stopped(calls):
    return calls.exists() and "stop" in calls.read_text()


def ctl(env, *args, timeout=60):
    return subprocess.run(["bash", str(ROOT / "deploy/fleet-ctl.sh"), *args], env=env,
                          capture_output=True, text=True, timeout=timeout)


@pytest.mark.parametrize("apps,bridge,message", [
    ("apps: [\n", "real", "cannot read"),
    ("apps:\n- name: bad\n  kind: no-such-kind\n", "real", "the new bridge cannot load"),
    ("apps:\n- name: web\n  kind: app\n", "real", "an app entry selects its runtime"),
    ("apps:\n- {name: gpu, kind: ziren-gpu, runtime: {executor: shim, driver: docker}, image: 'prover:1', port_base: 0, container_port: 8080}\n",
     "real", "set its elf_id"),
])
def test_upgrade_refuses_apps_yaml_the_new_bridge_cannot_load(tmp_path, apps, bridge, message):
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path, bridge=bridge)
    (prefix / "etc/apps.yaml").write_text(apps)
    result = ctl(env, "node", "upgrade", str(newbin), str(candidate))
    assert result.returncode != 0 and message in result.stderr, result.stderr
    assert "node was not stopped" in result.stderr
    assert not stopped(calls) and "old-node" in (prefix / "bin/fleet-node").read_text()


def release_scripts(tmp_path):
    scripts = tmp_path / "release/deploy"
    scripts.mkdir(parents=True)
    for name in ("node-start.sh", "fleet-watchdog.sh", "shim-start.sh", "install-node-services.sh"):
        (scripts / name).write_text((ROOT / "deploy" / name).read_text())
    return scripts


def test_upgrade_stages_the_release_runtime_without_selecting_or_restarting_it(tmp_path):
    import hashlib
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path)
    scripts = release_scripts(tmp_path)
    for name in ("trusted-shim-runtime", "trusted-router-tunnel"):
        executable(newbin.parent / name, f"echo {name}\n")
    apps = prefix / "etc/apps.yaml"
    before = apps.read_bytes()
    result = ctl(env, "node", "upgrade", str(newbin), str(candidate), "", str(scripts))
    assert result.returncode == 0, result.stderr
    for directory, name in (("trusted-shim", "trusted-shim-runtime"), ("trusted-router-tunnel", "trusted-router-tunnel")):
        content = (newbin.parent / name).read_bytes()
        staged = prefix / "libexec" / directory / hashlib.sha256(content).hexdigest() / name
        assert staged.read_bytes() == content and str(staged) in result.stderr
    assert apps.read_bytes() == before
    # Only the agent's unit restarts; the shim is never switched or touched.
    actions = [c for c in calls.read_text().splitlines() if not c.startswith("show ") and not c.startswith("is-active")]
    assert actions == ["stop zkm-fleet-node.service", "start zkm-fleet-node.service"]
    assert (prefix / "deploy/install-node-services.sh").read_text() == (ROOT / "deploy/install-node-services.sh").read_text()


@pytest.fixture
def shim_node(tmp_path):
    """A node with three staged shims, the newest broken, whose stand-in systemctl runs the
    one apps.yaml selects."""
    import hashlib
    prefix, commands = node_fixture(tmp_path)
    unit, program, pid = f"test-shim-{os.getpid()}.service", Path("/bin/sleep").read_bytes(), tmp_path / "pid"
    staged = []
    for age, name in enumerate(["old", "new", "broken"]):
        content = program + name.encode()
        path = prefix / "libexec/trusted-shim" / hashlib.sha256(content).hexdigest() / "trusted-shim-runtime"
        path.parent.mkdir(parents=True)
        path.write_bytes(content)
        path.chmod(0o755)
        os.utime(path, (1000 + age, 1000 + age))
        staged.append(path)
    apps = prefix / "etc/apps.yaml"
    apps.write_text(f'# mine\nshim_binary: "{staged[0]}"\nshim_daemon: true\napps: []\n')
    apps.chmod(0o640)
    services = prefix / "libexec/node-services" / unit
    services.parent.mkdir()
    services.write_text("[Service]\nKillMode=control-group\n")
    executable(commands / "systemctl", f'''case "$*" in
  "show --property=KillMode --value {unit}") sed -n s/^KillMode=//p {services} ;;
  "show --property=MainPID --value {unit}") cat {pid} ;;
  "restart {unit}") [ ! -f {pid} ] || kill "$(cat {pid})"
    "$(sed -n 's/^shim_binary: "\\(.*\\)"$/\\1/p' {apps})" 60 > /dev/null 2>&1 & echo $! > {pid}; sleep .2 ;;
esac
''')
    executable(prefix / "venv/bin/python", f"! grep -q {staged[2].parent.name} {apps}\n")
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix), "FLEET_NODE_SSH": "",
           "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_ETC": str(prefix / "etc"), "FLEET_SHIM_UNIT": unit}
    yield staged, apps, services, pid, env
    if pid.exists():
        subprocess.run(["kill", pid.read_text().strip()])


def test_node_shim_switches_and_goes_back(shim_node):
    (old, new, _), apps, services, pid, env = shim_node
    before = apps.read_text()
    dry = ctl(env, "-n", "node", "shim", new.parent.name)
    assert dry.returncode == 0 and apps.read_text() == before and not pid.exists(), dry.stderr
    result = ctl(env, "node", "shim", new.parent.name)
    assert result.returncode == 0, result.stderr
    assert apps.read_text() == before.replace(str(old), str(new)) and apps.stat().st_mode & 0o777 == 0o640
    assert os.readlink(f"/proc/{pid.read_text().strip()}/exe") == str(new)
    assert "KillMode=process\n" in services.read_text()
    assert f"node shim {old.parent.name}" in result.stdout
    assert ctl(env, "node", "shim", old.parent.name).returncode == 0 and apps.read_text() == before


def test_a_shim_that_fails_its_check_is_switched_back(shim_node):
    (old, _, broken), apps, _, pid, env = shim_node
    before = apps.read_text()
    result = ctl(env, "node", "shim")  # the newest staged one
    assert result.returncode != 0 and broken.parent.name in result.stderr and "previous shim again" in result.stderr
    assert apps.read_text() == before and os.readlink(f"/proc/{pid.read_text().strip()}/exe") == str(old)


def test_a_shim_with_another_checksum_is_refused(shim_node):
    (_, new, _), apps, _, pid, env = shim_node
    new.write_bytes(b"changed")
    result = ctl(env, "node", "shim", new.parent.name)
    assert result.returncode != 0 and "checksum" in result.stderr and not pid.exists()
    assert ctl(env, "node", "shim", "0" * 64).returncode != 0


def test_a_runtime_that_cannot_be_staged_stops_the_upgrade_before_the_agent(tmp_path):
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path)
    scripts = release_scripts(tmp_path)
    executable(newbin.parent / "trusted-shim-runtime", "exit 0\n")
    (newbin.parent / "trusted-router-tunnel").write_text("not executable\n")
    result = ctl(env, "node", "upgrade", str(newbin), str(candidate), "", str(scripts))
    assert result.returncode != 0 and "node was not stopped" in result.stderr
    assert not stopped(calls) and "old-node" in (prefix / "bin/fleet-node").read_text()


def test_remote_upgrade_ships_the_runtime_binaries_for_staging(tmp_path):
    commands, log, shipped = tmp_path / "bin", tmp_path / "ssh.log", tmp_path / "scp.log"
    executable(commands / "ssh", f'case "$2" in *" node upgrade "*) printf "%s\\n" "$2" > {log};; esac\n')
    executable(commands / "scp", f'echo "$*" >> {shipped}\n')
    newbin = tmp_path / "release/bin/fleet-node"
    for name in ("fleet-node", "trusted-shim-runtime", "trusted-router-tunnel"):
        executable(newbin.parent / name, "exit 0\n")
    bridge = tmp_path / "release/bridge"
    (bridge / "fleet_bridge").mkdir(parents=True)
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(tmp_path / "control"),
           "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": "gpu-host"}
    result = ctl(env, "node", "upgrade", str(newbin), str(bridge), "", str(release_scripts(tmp_path)))
    assert result.returncode == 0, result.stderr
    args = shlex.split(log.read_text())
    stage = str(Path(args[args.index("--") + 3]).parent)
    for name in ("trusted-shim-runtime", "trusted-router-tunnel"):
        assert f"{newbin.parent / name} gpu-host:{stage}/{name}" in shipped.read_text()

def remote_control(tmp_path, **settings):
    """A control prefix whose node commands go over a stand-in ssh: the node answers `node name`
    with gpu-a, and every other script run is logged."""
    prefix = tmp_path / "control"
    (prefix / "bin").mkdir(parents=True)
    (prefix / "etc").mkdir()
    commands, log = tmp_path / "bin", tmp_path / "ssh.log"
    executable(commands / "ssh", f'case "$2" in *" node name "*) echo gpu-a;; *"bash -s"*) printf "%s\\n" "$2" >> {log};; esac\n')
    executable(commands / "scp", "exit 0\n")
    env = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
           "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_NODE_SSH": "gpu-host", **settings}
    return prefix, env, log


def test_remote_commands_forward_the_node_settings_given_here(tmp_path):
    prefix, env, log = remote_control(tmp_path, FLEET_ETC="/srv/fleet etc", FLEET_ENV="/srv/fleet etc/watchdog.env",
                                      FLEET_NODE_UNIT="fleet-agent.service")
    result = ctl(env, "node", "rollback")
    assert result.returncode == 0, result.stderr
    words = shlex.split(log.read_text())
    assert words[0] == "FLEET_CTL_ON_NODE=1" and words[1] == "FLEET_PREFIX=$HOME/app/fleet"
    assert words[2:5] == ["FLEET_ETC=/srv/fleet etc", "FLEET_ENV=/srv/fleet etc/watchdog.env",
                          "FLEET_NODE_UNIT=fleet-agent.service"]
    assert words[words.index("--") + 1:] == ["node", "rollback"]


def test_remote_commands_forward_only_the_settings_that_are_set(tmp_path):
    prefix, env, log = remote_control(tmp_path)
    result = ctl(env, "node", "rollback")
    assert result.returncode == 0, result.stderr
    for name in ("FLEET_ETC", "FLEET_ENV", "FLEET_NODE_UNIT"):
        assert name not in log.read_text()

def scheduler_view(tmp_path, prefix, env, record, name="gpu-a"):
    """A stand-in fleetctl answering `--json node NAME` with RECORD (None: it fails)."""
    import json
    token = tmp_path / "admin.token"
    token.write_text("secret\n")
    asked = tmp_path / "fleetctl.calls"
    answer = "exit 1\n" if record is None else f"cat <<'JSON'\n{json.dumps(record)}\nJSON\n"
    executable(prefix / "bin/fleetctl", f'echo "$FLEET_TOKEN_FILE $*" >> {asked}\n' + answer)
    (prefix / "etc/watchdog.env").write_text(f"FLEET_HOME={prefix}\nFLEET_NODE_NAME={name}\n")
    executable(Path(env["PATH"].split(":")[0]) / "sleep", "exit 0\n")
    return {**env, "FLEET_TOKEN_FILE": str(token)}, asked, token


@pytest.mark.parametrize("record,ok", [
    ({"name": "gpu-a", "ready": True, "draining": False, "heartbeat_age_ms": 0}, True),
    ({"name": "gpu-a", "ready": False, "draining": True, "heartbeat_age_ms": 0}, True),
    # The last accepted report predates the restart: the new agent was never heard from.
    ({"name": "gpu-a", "ready": True, "draining": False, "heartbeat_age_ms": 600000}, False),
    ({"name": "gpu-a", "ready": False, "draining": False, "heartbeat_age_ms": 0}, False),
    (None, False),
])
def test_upgrade_waits_for_a_ready_report_newer_than_the_restart(tmp_path, record, ok):
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path)
    env, asked, token = scheduler_view(tmp_path, prefix, env, record)
    result = ctl(env, "node", "upgrade", str(newbin), str(candidate))
    assert asked.read_text().splitlines()[0] == f"{token} --json node gpu-a"
    if ok:
        assert result.returncode == 0, result.stderr
        assert "draining" in result.stdout if record["draining"] else "reports gpu-a READY" in result.stdout
    else:
        assert result.returncode != 0
        assert "no READY report from gpu-a" in result.stderr
        assert "node did not reconnect; run: fleet-ctl.sh node rollback" in result.stderr


def test_rollback_waits_for_the_scheduler_too(tmp_path):
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path)
    assert ctl(env, "node", "upgrade", str(newbin), str(candidate)).returncode == 0
    env, asked, token = scheduler_view(tmp_path, prefix, env, {"name": "gpu-a", "ready": True, "heartbeat_age_ms": 10**6})
    result = ctl(env, "node", "rollback")
    assert result.returncode != 0 and "restored node did not reconnect" in result.stderr
    assert "old-node" in (prefix / "bin/fleet-node").read_text()


def test_without_fleetctl_the_log_check_stands_with_a_warning(tmp_path):
    prefix, commands, candidate, newbin, calls, env = checked_node(tmp_path)
    (prefix / "etc/watchdog.env").write_text("FLEET_NODE_NAME=gpu-a\n")
    result = ctl(env, "node", "upgrade", str(newbin), str(candidate))
    assert result.returncode == 0, result.stderr
    assert "warning: cannot ask the scheduler about gpu-a" in result.stderr
    assert "confirm it is READY in: fleetctl node" in result.stderr


@pytest.mark.parametrize("command", ["upgrade", "rollback"])
@pytest.mark.parametrize("age,ok", [(0, True), (10**6, False)])
def test_remote_upgrade_and_rollback_ask_the_scheduler_from_the_control_host(tmp_path, command, age, ok):
    prefix, env, log = remote_control(tmp_path)
    env, asked, token = scheduler_view(tmp_path, prefix, env, {"name": "gpu-a", "ready": True, "heartbeat_age_ms": age})
    args = ["node", "rollback"]
    if command == "upgrade":
        newbin = tmp_path / "release/bin/fleet-node"
        executable(newbin, "exit 0\n")
        (tmp_path / "release/bridge/fleet_bridge").mkdir(parents=True)
        args = ["node", "upgrade", str(newbin), str(tmp_path / "release/bridge")]
    result = ctl(env, *args)
    # The node's own run leaves the scheduler to the control host.
    assert "FLEET_CTL_ON_NODE=1" in log.read_text()
    assert asked.read_text().splitlines()[0] == f"{token} --json node gpu-a"
    if ok:
        assert result.returncode == 0 and "reports gpu-a READY" in result.stdout, result.stderr
    else:
        hint = "run: fleet-ctl.sh node rollback" if command == "upgrade" else "restored node did not reconnect"
        assert result.returncode != 0 and hint in result.stderr


def test_the_control_host_finds_its_admin_token_where_compose_env_puts_its_config(tmp_path):
    """FLEET_ETC set for the node names a directory on the node; the control host's own is in compose.env."""
    prefix, env, log = remote_control(tmp_path, FLEET_ETC="/srv/node etc", HOME=str(tmp_path / "home"))
    env, asked, _ = scheduler_view(tmp_path, prefix, env, {"name": "gpu-a", "ready": True, "heartbeat_age_ms": 0})
    del env["FLEET_TOKEN_FILE"]
    control_etc = tmp_path / "control etc"
    control_etc.mkdir()
    (control_etc / "admin.token").write_text("secret\n")
    (prefix / "compose.env").write_text(f"FLEET_ETC={control_etc}\n")
    result = ctl(env, "node", "rollback")
    assert result.returncode == 0 and "reports gpu-a READY" in result.stdout, result.stderr
    assert asked.read_text().splitlines()[0] == f"{control_etc / 'admin.token'} --json node gpu-a"


def test_a_dry_run_on_the_node_takes_the_files_it_never_shipped_for_local_files(tmp_path):
    """A remote dry run ships nothing, so the node sees paths to no files: it prints the local
    upgrade of just those files, not a download of a release named after them."""
    prefix, commands = node_fixture(tmp_path)
    executable(commands / "curl", f"echo called >> {tmp_path / 'curl.log'}\nexit 1\n")
    stage = tmp_path / "fleet-ctl-stage"  # never created
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_CTL_ON_NODE": "1", "FLEET_NODE_SSH": ""}
    result = subprocess.run(
        ["bash", str(ROOT / "deploy/fleet-ctl.sh"), "-n", "node", "upgrade", f"{stage}/fleet-node", f"{stage}/bridge"],
        env=environment, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    assert not (tmp_path / "curl.log").exists() and "curl" not in result.stdout, result.stdout
    assert f"+ install -m 755 {stage}/fleet-node {prefix}/bin/fleet-node.new" in result.stdout, result.stdout
    assert (f"+ rm -rf {prefix}/bridge/fleet_bridge\n+ cp -a {stage}/bridge/fleet_bridge {prefix}/bridge/"
            in result.stdout), result.stdout
    assert "fleet-proof-app" not in result.stdout and "node-start.sh" not in result.stdout, result.stdout
    assert (prefix / "bin/fleet-node").read_text() == "#!/bin/bash\necho old-node\n", "a dry run changes nothing"


def test_remote_upgrade_preserves_scripts_position_without_a_proof_app(tmp_path):
    prefix, commands = node_fixture(tmp_path)
    newbin = tmp_path / "fleet-node"
    executable(newbin, "exit 0\n")
    newbridge = tmp_path / "bridge"
    (newbridge / "fleet_bridge").mkdir(parents=True)
    newscripts = tmp_path / "scripts"
    newscripts.mkdir()
    for name in ("node-start.sh", "fleet-watchdog.sh", "shim-start.sh", "install-node-services.sh"):
        (newscripts / name).write_text("#!/bin/bash\n")
    remote_command = tmp_path / "remote-command"
    executable(commands / "scp", "exit 0\n")
    executable(commands / "ssh", 'case "$2" in *"bash -s"*) printf "%s\\n" "$2" > "$SSH_LOG";; esac\n')
    environment = {**os.environ, "PATH": f"{commands}:{os.environ['PATH']}", "FLEET_PREFIX": str(prefix),
                   "FLEET_CTL_ENV": str(tmp_path / "none.env"), "FLEET_CTL_ON_NODE": "0",
                   "FLEET_NODE_SSH": "gpu-node", "SSH_LOG": str(remote_command)}
    result = subprocess.run(
        ["bash", str(ROOT / "deploy/fleet-ctl.sh"), "node", "upgrade", str(newbin), str(newbridge), "", str(newscripts)],
        env=environment, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr
    args = shlex.split(remote_command.read_text())
    upgrade = args[args.index("--") + 1:]
    assert upgrade[:2] == ["node", "upgrade"]
    stage = str(Path(upgrade[2]).parent)
    assert upgrade[2:] == [f"{stage}/fleet-node", f"{stage}/bridge", "", f"{stage}/scripts"]
