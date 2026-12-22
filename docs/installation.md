# Installation

`deploy/setup.sh` downloads a GitHub Release package, verifies its SHA-256
checksums and runs `deploy/install.sh` with the packaged binaries.

| Machine | Required software |
|---|---|
| Control host | Docker with Compose v2, curl, OpenSSL, Python 3 |
| Execution node | Docker, Python ≥ 3.10 with `venv`, cron, curl |
| GPU node | Execution node software, NVIDIA driver ≥ 570, NVIDIA container toolkit |

## Control host

```bash
curl -fsSL https://raw.githubusercontent.com/ProjectZKM/zkm-fleet/v0.2.57/deploy/setup.sh | bash -s -- \
  --version v0.2.57 control --public-url https://fleet.example:8905 \
  --tls-names stage,fleet.example --prefix "$HOME/app/fleet" --etc "$HOME/app/fleet/etc"
```

This pulls the release's scheduler image from GHCR and starts the scheduler, Postgres, the HTTPS
gateway and MCP with Docker Compose. Add `--no-mcp` to leave MCP out. The OpenShell
gateway and Trustee AS are optional Compose profiles, set up [below](#trustee-attestation-service).
Keep `stage` in `--tls-names`: the HTTPS gateway requires that name on the scheduler's
certificate. The installer creates the cluster token, a private TLS CA and the first
administrator token in `etc/admin.token`, installs `deploy/fleet-ctl.sh` under the
prefix, and puts `fleetctl` on the PATH. That `fleet-ctl.sh` is the version from the
last install; for upgrades, use the new release's copy ([maintenance](maintenance.md#upgrading)).
It links `~/.local/bin/fleetctl` and `~/.config/zkm-fleet/admin.token` to this
installation only when they are missing or dangling. Links to another
installation are kept, so a second prefix (a rehearsal or a test) never
redirects your existing `fleetctl`. The installer prints the command to switch.
Scheduler settings are in `etc/fleet.yaml`
(see [fleet.example.yaml](../deploy/fleet.example.yaml)). Re-running the installer keeps
the `compose.env` settings it doesn't own, such as `GATEWAY_BIND` and the
`trustee` profile, and applies `deploy/docker-compose.override.yml`.

## Execution node

Copy the control host's `etc/cluster.token` to the node (mode 600), and its
`etc/tls/ca.pem` when using the private CA. Then run on the node:

```bash
curl -fsSL https://raw.githubusercontent.com/ProjectZKM/zkm-fleet/v0.2.57/deploy/setup.sh | bash -s -- \
  --version v0.2.57 node --name gpu-1 --scheduler https://fleet.example:8905 \
  --cluster-token "$HOME/cluster.token" --scheduler-ca "$HOME/ca.pem" \
  --prefix "$HOME/app/fleet" --etc "$HOME/app/fleet/etc" --cuda 0,1,2,3 --cpus 32
```

`--cpus` and `--cuda` set `node_cpus` and `node_gpus` in `etc/apps.yaml`: the CPUs and
GPUs the node hands out. Omit `--cuda` for a CPU-only node and `--cpus` to let the node
count its CPUs (without `node_gpus` it uses every GPU `nvidia-smi` lists). The
node needs outbound HTTPS (HTTP/2) to port 8905. A cron watchdog keeps
the agent running. With `--no-cron` the installer adds no watchdog and starts nothing:
supervise `deploy/node-start.sh` yourself, as `deploy/fleet-watchdog.sh` does. Re-running the
installer keeps the node's settings in `etc/watchdog.env` (name, CA, work and jobs
directories) and its `node_cpus` and `node_gpus` unless you pass their flags again.
Configure the node's apps and batches in `etc/apps.yaml` and `etc/batches.yaml`
(see the [app](../deploy/apps.example.yaml) and
[batch](../deploy/batches.example.yaml) examples).

Verify on the control host:

```bash
fleetctl node gpu-1
```

### Nodes with persistent shim services

For a package containing `trusted-shim-runtime`, add `--with-shim` to the node
installation command. It requires systemd and sudo access. This installs two
independent units, `zkm-fleet-node.service` and `zkm-fleet-shim.service`; it does not install a new cron entry. Existing watchdog
entries read `FLEET_NODE_SUPERVISED=1` from the same `watchdog.env`.

For the first supervisor conversion, comment out the node's watchdog line with
`crontab -e` (cron would restart the agent within a minute), then stop only the
existing control agent with SIGTERM to `fleet-node` and wait for it to exit; leave
the shim and application containers running. The installer takes `node-agent.lock`
before replacing files and refuses a live agent. Restore the cron line afterwards:
with `FLEET_NODE_SUPERVISED=1` in `watchdog.env` it leaves the agent to systemd.
After conversion, use `fleet-ctl node upgrade` for upgrades. A failed service handover
restores `apps.yaml` and `watchdog.env` and disables the units it enabled, keeping
the previous watchdog ownership: restoring the cron line resumes it.
Existing systemd units and drop-ins are preserved. Review any operator-written
units separately; the installer never replaces their user, environment or command.

The installer adds `shim_binary`, `shim_state_dir`, and `shim_daemon: true` to
the existing `apps.yaml` only when shim has not been configured. The executable
is pinned under `libexec/trusted-shim/<sha256>/`. Reinstalling stages new artifacts
without switching the running shim or restarting its service. Keep the state path
short enough that `state/control.sock` is under Linux's 108-byte Unix socket limit.
Configure `shim_network` in that same file for service forwarding; runtime drivers
and network credentials retain their existing validation and authorization.
A release package also carries the pinned Chisel tunnel helper
(`trusted-router-tunnel`, built from the Router revision the bundled shim locks and
recorded in `VERSION`). The installer stages it under
`libexec/trusted-router-tunnel/<sha256>/` and prints that path, but never selects
it: without `shim_network.tunnel_binary` the existing transport is kept. Selecting
it is a [maintenance step](maintenance.md#execution-node).
The installer preserves existing YAML text and mode, validates the pinned binary's
hash and publishes it atomically. The node waits for shim readiness before connecting.

An existing stdio shim allocation keeps its
transport and executable: the installer refuses to silently convert it to daemon
mode. Introduce daemon mode on a new node, or explicitly drain and clean up those
shim allocations first.

### Nodes that run pods

Pods of [apps with pods](reference.md#pods) each get an image-file disk with a
hard size, which a small root helper, `trusted-shim-disk` (in the release's `bin/`),
creates, mounts and deletes under `/var/lib/trusted-shim/disks`. It needs util-linux and
e2fsprogs. Install it root-owned, let the node's user run exactly it through sudo, and
name it and the space pods' disks may take in `etc/apps.yaml`:

```bash
sudo install -o root -g root -m 0755 bin/trusted-shim-disk /usr/local/libexec/trusted-shim-disk
echo "$USER ALL=(root) NOPASSWD: /usr/local/libexec/trusted-shim-disk" | sudo tee /etc/sudoers.d/trusted-shim-disk
```

```yaml
shim_disk_helper: /usr/local/libexec/trusted-shim-disk
disk_budget_gb: 2000      # what pods' disk images may take, in GiB
```

The persistent shim reads `shim_disk_helper` when `zkm-fleet-shim.service` starts. A
node reports `shim-pods-v1`, and takes pods, once its shim has the disk helper
and `disk_budget_gb` is above 0.

A node with `shim_openshell` also takes [policy-bound pods](reference.md#pods), and
reports `shim-openshell-disks-v1` too. Its shim (trusted-shim `b4dc8be` or later) mounts
each pod's disk and gives it to the OpenShell gateway's Docker driver as a local volume
backed by the disk, `fleet-disk-<disk id>`, with the labels the node's resource admission
requires. The driver admits it as it admits a launch's durable volumes, so it needs no
bind mounts enabled.

### Nodes that run OpenShell sandboxes

An app with an [OpenShell policy](reference.md#proofs) runs in a sandbox that OpenShell's
stock Docker compute driver creates on its node; the shim reaches that driver on a private
socket. The node needs:

- **Linux 6.2 or later.** The sandbox supervisor requires Landlock ABI 3 and starts no
  sandbox without it. On Ubuntu 22.04 that is the HWE kernel (`linux-generic-hwe-22.04`).
  Before booting a new kernel, make sure every out-of-tree module gets built for it: an
  NVIDIA driver installed from NVIDIA's `.run` file has its source in
  `/usr/src/nvidia-VERSION`; register it with DKMS (`dkms add`, `dkms build` and
  `dkms install -m nvidia -v VERSION -k KERNEL`). Check `nvidia-smi` after the reboot.
  Network file systems that apps mount must be in `/etc/fstab` (with `_netdev,nofail`)
  so they are back before the apps start.
- **Docker Engine 28 or later**, the driver's minimum. With `"live-restore": true` in
  `/etc/docker/daemon.json` (`systemctl reload docker` applies it), a Docker upgrade or
  restart leaves the node's containers running.
- **For GPUs, an NVIDIA CDI spec.** The driver hands a sandbox its GPUs as CDI devices
  (`nvidia.com/gpu=ID`), which Docker 28 and later resolve from `/etc/cdi`. Generate the
  spec with `sudo nvidia-ctk cdi generate --output=/etc/cdi/nvidia.yaml`, check it with
  `nvidia-ctk cdi list`, and generate it again after every NVIDIA driver upgrade.

Build the driver, `openshell-driver-docker`, from the OpenShell fork and revision pinned in
Fleet's `Cargo.lock` (`cargo build --locked --release -p openshell-driver-docker`), against
a glibc no newer than the node's: for a glibc 2.31 node, build in a `rust:*-bullseye`
container. Install it as `$FLEET_PREFIX/openshell/bin/openshell-driver-docker`, where
`FLEET_PREFIX` is the node's `--prefix` (`/home/fleet/app/fleet` in the examples below).

The supervisor image is the stock OpenShell supervisor with trusted-shim's socket helper
added. Build it from trusted-shim's `docker/openshell/Dockerfile.supervisor`, with a static
`trusted-shim-socket` built at the trusted-shim revision in Fleet's `Cargo.lock` in the
build context:

```bash
# in a trusted-shim checkout at that revision
RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked \
  --target x86_64-unknown-linux-gnu --bin trusted-shim-socket
mkdir ctx && cp docker/openshell/Dockerfile.supervisor ctx/Dockerfile
cp target/x86_64-unknown-linux-gnu/release/trusted-shim-socket ctx/
docker build --build-arg SUPERVISOR_IMAGE=quay.io/ai-openshell/supervisor@sha256:DIGEST \
  -t zkm-fleet/openshell-supervisor:VERSION ctx
docker pull quay.io/ai-openshell/sandbox@sha256:DIGEST   # the same OpenShell version
```

The driver names both images by their local image ID (`docker image inspect -f
'{{.Id}}' IMAGE`), which with Docker's classic image store differs from the registry
digest. `docker save IMAGE... | ssh OTHER-NODE docker load` copies them to another node
with the same IDs, so the nodes can share one driver configuration,
`$FLEET_PREFIX/openshell/driver.toml` (mode 0600):

```toml
sandbox_label = "fleet"
grpc_endpoint = "https://fleet.example:8905"          # the control host's HTTPS gateway
guest_tls_ca = "/home/fleet/app/fleet/openshell/gateway-ca.pem"   # verifies its certificate
sandbox_runtime_image = "sha256:SANDBOX-IMAGE-ID"
supervisor_image = "sha256:SUPERVISOR-IMAGE-ID"
allow_driver_config = true                             # GPUs and durable mounts
```

Run the driver as the node's user, in its own systemd unit:

```ini
[Unit]
Description=OpenShell native Docker driver for Fleet's shim
After=docker.service
Requires=docker.service

[Service]
User=fleet
Group=fleet
RuntimeDirectory=openshell
RuntimeDirectoryMode=0700
Environment=XDG_STATE_HOME=/home/fleet/app/fleet/openshell/state
Environment=XDG_CONFIG_HOME=/home/fleet/app/fleet/openshell/config
ExecStart=/home/fleet/app/fleet/openshell/bin/openshell-driver-docker \
  --config /home/fleet/app/fleet/openshell/driver.toml --bind-socket /run/openshell/compute.sock
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Then add `shim_openshell` to the node's `etc/apps.yaml`, with `supervisor_image` set to the
same image ID ([reference](reference.md#proofs)), and restart `zkm-fleet-shim` and
`zkm-fleet-node`. The node then reports the `shim-openshell-*-v1` capabilities.

### Trustee Attestation Service

The optional `trustee` Compose profile includes the unmodified, digest-pinned
`trustee-as` image. To enable it, add `trustee` to `COMPOSE_PROFILES` in
`$FLEET_PREFIX/compose.env` (`FLEET_PREFIX` is the control host's `--prefix`), for
example `COMPOSE_PROFILES=mcp,trustee`, so later full `up -d` runs and re-installs
keep it, and start it with the installed stack:

```bash
COMPOSE=(docker compose --env-file "$FLEET_PREFIX/compose.env" -p zkm-fleet
  -f "$FLEET_PREFIX/deploy/docker-compose.yml")
# Add -f "$FLEET_PREFIX/deploy/docker-compose.override.yml" when the site has one.
"${COMPOSE[@]}" up -d trustee-as
```

TDX DCAP ZK admission does not require AS; legacy SNP/sample profiles and explicitly configured prechecks still use it. It verifies TEE evidence; Attestation Agent remains inside the
node's confidential VM. The AS does not need TEE devices or a Docker socket.
Compose explicitly selects upstream `LocalFs` storage for policies and reference
values via the upstream service config `deploy/trustee/as.json`, using the
`trustee-data` volume; upstream defaults to memory storage.
Preserve this volume in backups; do not remove it during upgrades. Release packages
include the AS configuration; scheduler upgrades back it up and rollbacks restore
it. Scheduler-only upgrades do not restart AS. To introduce or update AS on an
existing control host, apply the installed Compose stack's `trustee-as` service
separately after reviewing site overrides.

AS listens at `trustee-as:50004` on the private Compose network with no host
port. Fleet's existing HTTPS ingress on port 8905 forwards only
`/attestation.AttestationService/AttestationEvaluate`. This route requires a client
certificate signed by Fleet's TLS CA with a URI SAN matching
`spiffe://fleet/trustee/node/<node-id>` (letters, digits, underscores and hyphens).
Other AS methods, including policy writes, are denied. Existing Fleet routes keep
their current application authentication; clients without certificates still work.
Forwarded identity headers cannot substitute for a validated certificate.

Provision a distinct, short-lived client certificate for each node. Generate its
private key and CSR on the node:

```bash
umask 077
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout node.key -out node.csr -subj /CN=gpu-1
```

Have the operator sign the CSR with client-auth usage and the approved node URI
SAN using the existing Fleet PKI. The installer leaves that CA's private key at
`$FLEET_ETC/tls/ca.key` on the control host (`FLEET_ETC` is its `--etc`), where the
scheduler and HTTPS gateway containers can read it, since they mount all of
`$FLEET_ETC`. Nothing reads it after the install: sign with it, then keep it offline.
For example, after reviewing
`node.csr`, the operator can sign it with OpenSSL (the node ID is an approved
enrollment identity):

```bash
printf '%s\n' 'extendedKeyUsage=clientAuth' \
  'subjectAltName=URI:spiffe://fleet/trustee/node/gpu-1' > node.ext
openssl x509 -req -in node.csr -CA "$FLEET_ETC/tls/ca.pem" \
  -CAkey "$FLEET_ETC/tls/ca.key" -CAcreateserial -days 1 \
  -extfile node.ext -out node.pem
```

Deliver only `node.pem` and the CA certificate to the node. In its existing
`apps.yaml`, set `shim_tee.trustee_endpoint: https://<fleet-host>:8905` and
`shim_tee.trustee_tls: {ca_file: NODE_ETC/tls/ca.pem, cert_file: NODE_ETC/tls/node.pem, key_file: NODE_ETC/tls/node.key}`,
with `NODE_ETC` written out as the node's absolute `--etc` directory.
The endpoint must match the gateway server certificate SAN. The node private key
must be owned by the shim UID with mode 0600; paths must be absolute and files
must not be symlinks. Restart shim after renewal to reload credentials; its runtime
containers survive that restart. This certificate authorizes AS appraisal only,
not Fleet scheduling, application access or launch admission. Fleet token
revocation does not revoke certificates; use short lifetimes and PKI rotation.
On an existing deployment, `fleet-ctl.sh scheduler upgrade` re-renders `gateway.yaml`
with this route and recreates the HTTPS gateway ([maintenance](maintenance.md#control-host)).

The opt-in `deploy/tests/test_trustee_ingress.py`, in a source checkout, exercises
the packaged Envoy configuration and stock AS with temporary certificates. Run it with
`FLEET_TEST_TRUSTEE_INGRESS=1` and `TRUSTEE_PROTO` pointing to the pinned
`trusted-shim/proto/attestation.proto`; it requires Docker, OpenSSL, protoc and
test-only grpcio/protobuf. If Docker cannot access `/tmp`, give pytest a
`--basetemp` directory on a Docker-visible filesystem. No prover is started.

The packaged configuration supports local sample-evidence acceptance.
Hardware rollout also requires operator-approved verifier/collateral and reference
value settings. The packaged service already runs
`grpc-as --socket 0.0.0.0:50004 --config-file /etc/trustee/as.json` with
`deploy/trustee/as.json` mounted read-only there, and upgrades replace that file: don't
edit it, but mount a site-owned `as.json` at `/etc/trustee/as.json` through
`deploy/docker-compose.override.yml`, keeping its storage paths under the persistent
volume. Supply persistent signing-key settings if AS tokens have external consumers.
A Trustee response is a precheck; shim still needs a verified remote RA receipt
before creation. No KBS, separate RVPS, local prover or TEE is launched here.

### OpenShell gateway

The scheduler can run the OpenShell gateway in its own process, with Fleet as its compute
driver; the control host install leaves it off. OpenShell is the shared access layer for
all runtime drivers. Without user rules it adds no restrictions beyond driver limits;
configured rules require native enforcement and never fall back to that default. Only the
node's shim/driver creates workloads: the gateway has no Docker socket or Fleet
administrator credentials. It runs only with the `policy_gateway.openshell` settings below.

The gateway listens on port 17670 on the Compose network, where the scheduler also answers
to `openshell-gateway`. Users and agents never call it: they use Fleet's API, and the
scheduler calls the gateway on their behalf as an operator, with its own client certificate
on that internal listener. Remote supervisors reach the gateway through the HTTPS gateway on
port 8905, which sends every `/openshell.*` call there; they authenticate with the bearer
tokens the gateway mints for their sandboxes.

After the control host install, create `$FLEET_ETC/openshell/` (`mkdir -m 700`) and
prepare these files in it, none empty and all owned by the `FLEET_UID:FLEET_GID` in
`compose.env`: `server.pem`, `server.key`, `ca.pem`, the Ed25519 launch-signing bundle
(`jwt.key`, `jwt.pub`, `jwt.kid`), and the upstream `gateway.toml` below. Private keys
and the directory must be mode 0600 and 0700, respectively. Issue a distinct Fleet
client certificate with `OU=operator` and client-auth usage; put its certificate and
key outside that directory, directly under `$FLEET_ETC`. The server certificate needs
`openshell-gateway` in its SANs. Sign them with Fleet's CA, whose key is
`$FLEET_ETC/tls/ca.key` ([above](#trustee-attestation-service)), so `ca.pem` is
`$FLEET_ETC/tls/ca.pem`; keep the key offline once these are signed. Do not regenerate
launch-signing keys or CA material during an upgrade.

```toml
[openshell]
version = 2
[openshell.gateway.gateway_jwt]
signing_key_path = "/etc/zkm-fleet/openshell/jwt.key"
public_key_path = "/etc/zkm-fleet/openshell/jwt.pub"
kid_path = "/etc/zkm-fleet/openshell/jwt.kid"
gateway_id = "fleet"
[openshell.gateway.mtls_auth]
enabled = false
operator_enabled = true
```

Use the reviewed proof guest and remote proof endpoint in the existing `fleet.yaml`
`policy_gateway` block; add its `openshell` settings as described in the
[runtime reference](reference.md#proofs), with these gateway arguments:

```yaml
    embedded_args: [--config, /etc/zkm-fleet/openshell/gateway.toml, --bind-address, 0.0.0.0,
      --port, "17670", --health-port, "8081",
      --db-url, "sqlite:///var/lib/zkm-fleet/openshell-gateway.db?mode=rwc",
      --tls-cert, /etc/zkm-fleet/openshell/server.pem,
      --tls-key, /etc/zkm-fleet/openshell/server.key,
      --tls-client-ca, /etc/zkm-fleet/openshell/ca.pem]
```

The gateway listens on loopback unless `--bind-address` says otherwise; `0.0.0.0` makes it
reachable on the Compose network, where the HTTPS gateway and the scheduler call it.
Set `gateway.endpoint` to `https://openshell-gateway:17670`. Its CA and operator
certificate/key paths must refer to files under `/etc/zkm-fleet`. Admission policy must
match the node driver. For native GPUs or durable `mounts`, run the node driver with an
admission policy that sets `allow_driver_config: true` and use the same acknowledgement
here; see [GPUs and durable storage](reference.md#proofs).
Do not enable this block until the approved guest and remote proof worker are ready.

Then start the gateway, on a new or an upgraded control host:

```bash
"$FLEET_PREFIX/deploy/fleet-ctl.sh" -n openshell up   # print the steps, change nothing
"$FLEET_PREFIX/deploy/fleet-ctl.sh" openshell up
```

`openshell up` checks the files above and the `policy_gateway.openshell` block, recreates
the scheduler, and waits for the scheduler's health check and then the gateway's on port
8081. If the gateway stops or cannot start, the scheduler logs why and starts it again after
a pause that doubles from a second to a minute; the rest of the scheduler keeps running. A
site that fronts the scheduler with its
own proxy instead of the packaged Envoy routes `/openshell.` the same way, over TLS to
`openshell-gateway:17670`. Remote supervisors set their `grpc_endpoint` to the HTTPS
gateway's address. HTTP/2 must be preserved. Nodes need
outbound connections only. Application streams continue through the independent data
router.

Back up the scheduler's `data_dir`, which holds the gateway's SQLite database and WAL
(`openshell-gateway.db*`; with the scheduler stopped or via a consistent SQLite backup),
with the launch-signing keys/PKI and Fleet's policy ledger together during maintenance. Keep
their current identities on recovery; never restore only one side of a delivered
allocation. Rail remains a library/proof guest and needs no separate service.

### A middleware on every node (`mandate-v2`)

Some supervisor middleware runs on each node, beside the sandboxes it serves: trusted-shim's
`ZactoAI/authority-v2`, the `mandate-v2` [runtime extension](reference.md#proofs), finds a
sandbox's binding in its own node's records. The gateway registers a middleware at one
address, and both it and every supervisor call that address. So register it on loopback,
the same port everywhere: a supervisor, which runs on its node's network (the driver's
default `supervisor_network_mode = "host"`), reaches its own node's shim there, and the
gateway, which cannot reach the nodes, reaches the scheduler there. The scheduler serves
only what the gateway asks of it (`Describe` and `ValidateConfig`, the same answers as a
node's) from its `policy_gateway.openshell.extensions`. The gateway does not start without
those answers, and the scheduler then keeps starting it again.

1. **TLS.** Make a CA for the middleware and, from it, a certificate for `IP:127.0.0.1`
   (`subjectAltName=IP:127.0.0.1`, `extendedKeyUsage=serverAuth`). The nodes and the
   scheduler may share it. The shim reads the certificate and its key only from regular
   files of mode 0600 owned by root or by the user it runs as.
2. **The gateway's credential.** The gateway signs what it sends a middleware with its
   launch-signing key. The middleware checks the issuer `openshell-gateway:` followed by
   `gateway_id` in `gateway.toml` (`openshell-gateway:fleet` above), the audience
   `urn:openshell:extension:middleware:ZactoAI/authority-v2`, and the public key in hex:
   `openssl pkey -pubin -in jwt.pub -outform DER | tail -c 32 | xxd -p -c 64`.
3. **The scheduler.** Add the registration to `gateway.toml`, and give the scheduler the
   same port, the gateway's credential and its certificate (under `$FLEET_ETC/openshell/`,
   owned by `FLEET_UID`), then run `fleet-ctl openshell up`:

   ```toml
   [[openshell.supervisor.middleware]]
   name = "ZactoAI/authority-v2"
   grpc_endpoint = "https://127.0.0.1:17690"
   tls_ca_cert_path = "/etc/zkm-fleet/openshell/middleware-ca.pem"
   max_payload_bytes = 262144
   timeout = "30s"
   ```

   ```yaml
   policy_gateway:
     openshell:
       # embedded_args, admission_policy and gateway as above.
       extensions:
         mandate-v2:
           listen: 127.0.0.1:17690
           gateway_issuer: openshell-gateway:fleet
           gateway_audience: urn:openshell:extension:middleware:ZactoAI/authority-v2
           gateway_public_key: <64 hex characters>
           tls_cert_file: /etc/zkm-fleet/openshell/middleware.pem
           tls_key_file: /etc/zkm-fleet/openshell/middleware.key
       # The apps (or namespaces) whose payloads may name each issuer; without a
       # binding, every mandate-v2 payload is refused.
       extension_issuers:
         mandate-v2:
           clawup: [clawup/agents]
   ```

   The shim also answers to `attestx/authority-v2`, the name in the policies of launches
   made with an earlier shim, which keep it for their lifetime. A deployment with such
   launches keeps its `gateway_audience` and registers both names at the same address,
   each with that audience:

   ```toml
   [[openshell.supervisor.middleware]]
   name = "attestx/authority-v2"
   audience = "urn:openshell:extension:middleware:attestx/authority-v2"
   # grpc_endpoint, tls_ca_cert_path, max_payload_bytes and timeout as above.

   [[openshell.supervisor.middleware]]
   name = "ZactoAI/authority-v2"
   audience = "urn:openshell:extension:middleware:attestx/authority-v2"
   # The same settings again.
   ```

4. **Each node.** Add `extensions.mandate-v2` to `shim_openshell` in its `etc/apps.yaml`
   and restart `zkm-fleet-shim` and `zkm-fleet-node`. Besides the scheduler's settings, the
   shim needs the Authority that decides each request: its URL, a file holding the token
   it gives this node (the same private-file rules as the key), and the Authority's
   public keys, `{"ed25519": hex, "ml-dsa-65": hex}`, all of which it must sign with. The
   shim's README documents these settings:

   ```yaml
   shim_openshell:
     # socket, admission_policy, ledger_endpoint and supervisor_image as before.
     extensions:
       mandate-v2:
         listen: 127.0.0.1:17690
         authority_url: https://authority.example
         authority_token_file: /home/fleet/app/fleet/mandate/authority.token
         authority_public_key: {ed25519: <hex>, ml-dsa-65: <hex>}
         gateway_issuer: openshell-gateway:fleet
         gateway_audience: urn:openshell:extension:middleware:ZactoAI/authority-v2
         gateway_public_key: <64 hex characters>
         tls_cert_file: /home/fleet/app/fleet/mandate/middleware.pem
         tls_key_file: /home/fleet/app/fleet/mandate/middleware.key
   ```

   The node reports `runtime-extension:mandate-v2` only while the shim serves the
   middleware. Configure the scheduler first: a node that reports it takes apps whose
   policies name `ZactoAI/authority-v2`, which a gateway without the registration refuses.

## Options

Fetch `setup.sh` from the release you are installing: the script and the package it
downloads move together. Omit `--version` to install the latest release.
`--keep-package` keeps the downloaded package for inspection. To install from a
source checkout instead, build the binaries and run `deploy/install.sh control|node
--bin target/release` with the same options. A Fleet build has no `trusted-shim-runtime`,
so for `--with-shim` copy it (and `trusted-router-tunnel`) from the release package's
`bin/` into that directory.

See [operations](operations.md) for workloads, and [maintenance](maintenance.md)
for upgrades, day-2 work and the one-time migrations between older releases.
