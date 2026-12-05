"""Validate isolation and persistence in the rendered control-plane deployment."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def control_compose(tmp_path, request):
    if not shutil.which("docker") or subprocess.run(
        ["docker", "compose", "version"], capture_output=True
    ).returncode:
        pytest.skip("Docker Compose v2 is required; no daemon is needed")
    # Do not inherit the operator's deployment paths or enabled profiles.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("FLEET_", "COMPOSE_"))}
    env.update(FLEET_SCHEDULER_IMAGE="fleet-test:local", FLEET_ETC=str(tmp_path),
               FLEET_UID="12345", FLEET_GID="12346")
    args = ["docker", "compose", "--env-file", "/dev/null", "-p", "fleet-config-test",
            "-f", str(ROOT / "deploy/docker-compose.yml")]
    if getattr(request, "param", None):
        args += ["--profile", request.param]
    result = subprocess.run(args + ["config", "--format", "json"], env=env,
                            capture_output=True, text=True, check=True)
    return json.loads(result.stdout)


def test_default_stack_leaves_the_optional_gateways_off(control_compose):
    # The OpenShell gateway exits without the scheduler's compute socket, which only
    # policy_gateway.openshell creates; fleet-ctl.sh openshell up turns it on.
    services = control_compose["services"]
    assert set(services) == {"postgres", "scheduler", "gateway"}


def test_scheduler_health_check_allows_a_slow_start(control_compose):
    # A busy scheduler loads its records before it listens; FLEET_CTL_HEALTH_WAIT is 300 s.
    check = control_compose["services"]["scheduler"]["healthcheck"]
    assert check["start_period"] in ("5m0s", "300s")
    healthcheck = next(line for line in (ROOT / "deploy/Dockerfile.scheduler").read_text().splitlines()
                       if line.startswith("HEALTHCHECK"))
    assert "--start-period=300s" in healthcheck.split(" CMD ")[0]


def test_the_embedded_openshell_gateway_is_reached_only_through_the_https_gateway(control_compose):
    services = control_compose["services"]
    scheduler, gateway = services["scheduler"], services["gateway"]
    # The scheduler publishes only its loopback API; the gateway's 17670 stays on the network,
    # under the name its server certificate carries.
    assert [p["published"] for p in scheduler["ports"]] == ["9191"]
    assert scheduler["ports"][0]["host_ip"] == "127.0.0.1"
    assert scheduler["networks"]["fleet"]["aliases"] == ["openshell-gateway"]
    # The OpenShell gateway trusts forwarded client certificates from this fixed address only.
    assert gateway["networks"]["fleet"]["ipv4_address"] == "172.28.250.12"
    envoy = yaml.safe_load((ROOT / "deploy/gateway.yaml.in").read_text())
    hcm = envoy["static_resources"]["listeners"][0]["filter_chains"][0]["filters"][0]["typed_config"]
    assert hcm["forward_client_cert_details"] == "SANITIZE_SET"
    assert hcm["set_current_client_cert_details"] == {"cert": True}
    routes = hcm["route_config"]["virtual_hosts"][0]["routes"]
    assert {"prefix": "/openshell."} in [r["match"] for r in routes]
    assert next(r for r in routes if r["match"] == {"prefix": "/openshell."})["route"]["cluster"] == "openshell"
    cluster = next(c for c in envoy["static_resources"]["clusters"] if c["name"] == "openshell")
    tls = cluster["transport_socket"]["typed_config"]
    assert tls["sni"] == "openshell-gateway"


@pytest.mark.parametrize("control_compose", ["trustee"], indirect=True)
def test_trustee_has_persistent_state_and_no_public_or_privileged_access(control_compose):
    service = control_compose["services"]["trustee-as"]
    assert service["profiles"] == ["trustee"]
    assert "@sha256:" in service["image"]
    assert not service.get("ports")
    assert service["read_only"] and service["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in service["security_opt"]
    assert not service.get("privileged") and not service.get("devices")
    assert service["command"] == ["grpc-as", "--socket", "0.0.0.0:50004", "--config-file", "/etc/trustee/as.json"]
    config_mount = next(v for v in service["volumes"] if v["target"] == "/etc/trustee/as.json")
    assert config_mount["type"] == "bind" and config_mount["read_only"]
    assert not config_mount["bind"].get("create_host_path", False)
    config = json.loads(Path(config_mount["source"]).read_text())
    assert config["rvps_config"]["type"] == "BuiltIn"
    assert config["storage_backend"]["storage_type"] == "LocalFs"
    assert config["storage_backend"]["backends"]["local_fs"]["dir_path"] == "/opt/confidential-containers/attestation-service"
    assert service["environment"]["QCNL_CONF_PATH"] == "/run/dcap/qcnl.conf"
    assert len(service["volumes"]) == 2
    mounts = [v for v in service["volumes"] if v["type"] == "volume"]
    assert len(mounts) == 1
    assert mounts[0]["type"] == "volume"
    assert mounts[0]["source"] == "trustee-data"
    assert mounts[0]["target"] == "/opt/confidential-containers/attestation-service"
    assert "trustee-data" in control_compose["volumes"]
