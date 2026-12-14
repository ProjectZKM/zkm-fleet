# Operations

Day-to-day work with `fleetctl`, once the [installation](installation.md) is done.
Nothing here needs SSH to a node.

On the control host, `fleetctl` uses the administrator's `etc/admin.token`.
Elsewhere, set `FLEET_URL` to the HTTPS gateway and `FLEET_TOKEN_FILE` (or
`--token-file`) to your token: an administrator's, or a namespace user's own. A
user token works within its namespace and tag, with what its permissions allow
([reference](reference.md#permissions)). Add `--json` for structured output.

## Daily commands

```bash
fleetctl node                   # machines: capacity, READY, heartbeats, the agent's VERSION
fleetctl node NAME              # one machine's record, with its CPU and GPU architecture
fleetctl app                    # every app with its state, allocation and node
fleetctl replica logs APP REPLICA -n 200   # a replica's last log lines, read on its node
fleetctl job -a                 # queued and running batch jobs and submitted proofs
fleetctl batch                  # batches with their newest jobs
fleetctl node drain NAME        # hold new placements on a machine (undrain to release)
```

`fleetctl --help` and each subcommand's `--help` list the rest.

## Namespaces and access

A namespace owns apps and batches and shares one GPU/CPU quota across them.

| Command | Does | Who |
|---|---|---|
| `fleetctl namespace` (`namespace list`) | List namespaces; JSON adds their quotas | Users see their own |
| `namespace create NAME --endpoint URL --out NAME.env` | Create it and its owner bundle for `scope=default` | Administrator |
| `namespace get NAME [--tag TAG]` | Show the quota and use, and the tags' caps and use | Users see their own namespace and tag |
| `namespace quota NAME [--tag TAG] --gpus N --cpus N` | Replace the namespace's or a tag's caps | Administrator |
| `namespace suspend NAME` / `resume NAME` | Block or restore its tokens; accepted work continues, and revoked tokens stay revoked | Administrator |

```bash
fleetctl namespace create alice --gpus 6 --cpus 64 \
  --endpoint http://127.0.0.1:51012 --out alice.env
fleetctl namespace quota alice --tag team=research --gpus 2 --cpus 16
fleetctl --token-file alice.token namespace get alice
```

Creating writes `alice.env`, `alice.token` and, with `--server-ca`, `alice.ca.pem`
beside it; give the bundle to the owner securely. `--endpoint` is the bundle's SDK
`ENDPOINT`, the owner's [app-owned proof endpoint](reference.md#app-owned-proof-endpoint),
and `--url` is Fleet's control API. Pass an existing CA certificate: `init tls` is for
installing the control host.

Each `quota` command replaces both caps: an omitted cap is unlimited, zero allows
none, and `namespace quota NAME` alone clears both. Quotas limit a namespace's share
of the node pool; [scaling](#configure-resources) sets an app's allocation, and
[maintenance](maintenance.md#changing-a-nodes-capacity) changes the pool. Tokens,
tags and quotas in full are in the [reference](reference.md#namespaces-tags-and-tokens).

## Configure resources

| Setting | Controls | Change it with |
|---|---|---|
| Node capacity | The total pool Fleet may allocate on a machine | `node_cpus`, `node_gpus`, `reserved_memory_gb` and `disk_budget_gb` in the node's `apps.yaml`; the installer's `--cpus` / `--cuda` set the first two |
| App allocation | GPUs and CPUs each replica reserves, the replica count, and a shim app's hard limits | `fleetctl app scale` |

CPU units are logical CPUs, and the node's pool can be smaller than the hardware.
`fleetctl node` shows total and free GPUs and CPUs, and apart from them the CPUs its
enabled apps reserve (`RESERVED CPUS`) and the sum of their hard limits
(`CPU LIMITS`, `MEMORY LIMITS GB`): limits beyond the node's CPUs mean its CPUs are
overcommitted. `fleetctl node NAME` also lists the node's `runtime_capabilities`:
what its shim and bridge support, which decides the runtimes and settings an app
can use there. App listings show configured allocations, disabled apps included,
not live use. Namespace and tag quotas cap reservations further; hard limits don't
count toward them.

`fleetctl node NAME` also shows what the machine runs on, detected once when its
agent starts: the CPU architecture and model, and each GPU's name, CUDA compute
capability, architecture (for example Blackwell), memory and driver. Agents
older than this report leave it out.

```bash
fleetctl --token-file zkm-owner.token --namespace zkm app scale ethproofs-z4 \
  --gpus 5 --cpus 96 --replicas 1
fleetctl --token-file zkm-owner.token --namespace zkm app scale ethproofs-z4   # desired, observed, status
fleetctl --token-file zkm-owner.token --namespace zkm app scale ethproofs-z4 --node gpu-1   # that node's part
fleetctl --token-file zkm-owner.token --namespace zkm app scale agent \
  --cpus 0 --cpu-limit 2 --memory-limit-gb 2   # a shim app that reserves no CPU, capped
```

`--cpus`, `--gpus` and `--replicas` set what the node reserves. `--cpu-limit` (CPUs,
fractions allowed) and `--memory-limit-gb` (GiB) set a shim app's hard limits per
replica; `--cpus 0` or a fraction needs both, and `memory_gb` in the app's settings
([reference](reference.md#apps)).

Scaling needs `manage` on the app and an online, ready node. It runs in the
background: check it until it's `complete` or `failed`. Omitted flags keep their
values, and a disabled app stays disabled. Replicas, GPUs and CPUs are the app's
settings, not a node's: `--replicas` is how many the app runs wherever the scheduler
places them, so a scale takes no `--node` (it only narrows what a check shows). When
an app runs on several nodes, each keeps the replicas it has up to the count, new
ones join a node that runs it, and a node left with none stops them and
removes the app from its `apps.yaml`, which frees its room; the app's data stays on
that node. A node that comes back with a copy of an app whose replicas all run
elsewhere removes it too, unless its entry is anchored to the machine (`machine`).
Resources are per replica, and the app's current allocation counts toward the room
for its new one. Scaling never adds node capacity.

A node's pool is `node_cpus` and `node_gpus` in its `apps.yaml`; left out, the node
counts its CPUs and GPUs. Its memory is the machine's less `reserved_memory_gb`
(default 4), and `disk_budget_gb` (default 0) is what pods' disks may take. Its
agent reads them when it starts, so follow the
[maintenance procedure](maintenance.md#changing-a-nodes-capacity).

## Apps and batches

App and job tables both show `TAG` and `STATE`: an app's state is its replicas'
readiness, a job's its progress. The same `--namespace` and `--tag` selectors work
for apps, batches and jobs.

```bash
fleetctl --namespace zkm --tag scope=default app
fleetctl --namespace pi --tag team=research batch
fleetctl --namespace pi --tag team=research job
```

### Apps

Create an app from a JSON file of its container settings, the keys of its
`apps.yaml` entry: `image`, `replicas`, `gpus`, `cpus`, `env`, and for a container
`command` and `port_base`. A proof app's container is a Ziren prover: give its
program and proof policy too, and its `kind` defaults to `ziren-gpu` (or set
`ziren-cpu`). The [reference](reference.md#apps) lists every setting.

```bash
fleetctl --token-file zkm-owner.token --namespace zkm app add model --spec model.json
fleetctl --token-file zkm-owner.token --namespace zkm app add eth --spec prover.json \
  --elf /path/to/program.elf --class latency --anchor exclusive --backend cuda
fleetctl --token-file zkm-owner.token --namespace zkm app enable model
fleetctl --token-file zkm-owner.token --namespace zkm app restart model
fleetctl --token-file zkm-owner.token --namespace zkm app disable model
```

**Proof apps.** A proof app proves either one program or any program of its namespace:

- **One program.** Give its ELF (`--elf FILE`) or its SHA-256 (`--elf-id`). Each
  program is its own app, and its endpoint runs with `--elf-id` (repeat it for
  several such apps).
- **Any program (shared prover).** Give `--elf-id` 64 zeros and `--anchor none`. One
  app per namespace proves every program sent to it, and its endpoint runs with
  `--any-program` instead of `--elf-id`. Set `FLEET_PK_CACHE` (2–4 to start) and
  `memory_gb` in its spec, since a replica keeps several programs' keys, and give
  `submit` tokens of its namespace only to trusted callers.

```bash
# One program:
fleetctl --namespace zkm app add eth --spec prover.json --elf-id FULL_ELF_SHA256
fleet-proof-app --scheduler URL --namespace NAMESPACE_ID --elf-id FULL_ELF_SHA256 \
  --storage-root /srv/eth --stage-addr 127.0.0.1:51012 --http-addr 127.0.0.1:51013
# Any program:
fleetctl --namespace zkm app add shared --spec prover.json --anchor none \
  --elf-id 0000000000000000000000000000000000000000000000000000000000000000
fleet-proof-app --scheduler URL --namespace NAMESPACE_ID --any-program \
  --storage-root /srv/shared --stage-addr 127.0.0.1:51014 --http-addr 127.0.0.1:51015
```

Run the endpoint on the machine of its app's provers, with the same storage root
(`proof_storage_root`). See [proof apps](reference.md#apps) and the
[app-owned proof endpoint](reference.md#app-owned-proof-endpoint).

An app starts disabled and on no node. Its first `app enable` places it: the
scheduler picks a ready node big enough for all its replicas, preferring one where
they fit now, has that node add the entry to its `apps.yaml`, and starts it. Users
don't choose the node, and app names are unique across the fleet.

Disabling drains the replicas and releases their resources after cleanup; the app's
durable data stays. `app restart` disables an enabled app and enables it again in
one call, so every replica starts afresh. An interrupted EthProofs block is retried from its saved cursor,
and its [shutdown rules](../apps/ethproofs/README.md#operate-and-recover) say how to
finish an in-flight proof first. `node drain` stops new proof and batch placements,
but not an app's own work, such as EthProofs' block stream.

### Batches

Register a batch's image and policy once, then submit jobs to it:

```bash
fleetctl --token-file pi-owner.token --namespace pi batch add gpu-test \
  --image nvidia/cuda:12.8.0-base-ubuntu22.04 --priority 10
# An administrator approves host storage and a runtime user before jobs mount it:
fleetctl --namespace pi batch update gpu-test --allow /data/models --user 1000:1000
fleetctl --token-file pi-owner.token batch submit gpu-test --gpus 1 --cpus 2 \
  --mount /data/models:ro -- nvidia-smi
fleetctl --token-file pi-owner.token batch gpu-test             # the batch and its newest jobs
fleetctl --token-file pi-owner.token job --type batch -a        # queued and running batch jobs
fleetctl --token-file pi-owner.token batch logs JOB_ID -f
fleetctl --token-file pi-owner.token batch cancel JOB_ID
fleetctl --token-file pi-owner.token batch priority gpu-test 20
```

The namespace must exist first ([administrator workflow](reference.md#administrator-workflow)).
Each job gets a workspace in its node's `FLEET_JOBS_DIR/JOB_ID/`, normally
`~/app/fleet/work/jobs/JOB_ID/`, with `FLEET_OUT` as its output directory; Fleet
supplies status and logs, and the job's results live in the owner's storage. Nodes
can also configure batches in `etc/batches.yaml`, as apps in `etc/apps.yaml`, where
the scheduler writes the apps it places. SDK clients use their app's endpoint;
`fleetctl` and MCP use the control-plane URL.

## Public explorer

The scheduler can serve a public explorer of some provers, for anyone and with no
token. A prover is an app or a batch, and its jobs are the app's proofs or the batch's
runs. The explorer shows the totals, a pie of each prover's proofs in the last 24 hours
or the last 3 or 7 UTC days beside their last 7 days per day, and the latest jobs of all listed provers in one list; the provers, each
with a page of its own and its jobs; and a page for each job. It reads the scheduler's
own records when asked,
so it adds no database, table or indexer.

List the namespaces it shows in `fleet.yaml`. It shows every app and batch in them, one
added later included, with no change here and no restart; but pod apps, removed ones and
those in `hide`. An app or batch of another namespace is never shown nor counted:

```yaml
explorer:
  listen: 0.0.0.0:9300              # a port of its own; only the explorer answers on it
  title: Prover Explorer            # optional
  namespaces: [zkm, clawup-mandate]
  labels:                           # optional: the name shown, by namespace/name
    zkm/goat-proof-builder-v7: GOAT BitVM Testnet
    clawup-mandate/clawup-mandate-prover: Mandate
  hide:                             # optional: by namespace/name
    - zkm/ziren-gpu-build
    - clawup-mandate/clawup-mandate-prover-endpoint
```

A namespace is named by its name or id, in `namespaces`, `labels` and `hide` alike. The
page shows each app and batch by its `label`, or else by its own name: never a namespace,
nor any job's owner, client id, inputs, outputs or error text. Labels must be unique, of
1-64 printable characters; one with no label whose own name is another's label is not
shown. Hide what proves nothing, such as an endpoint app or a build batch. A request
refused before it ran is not shown.

Each prover shows its status and replicas now, and what it has done in all and in the
last 24 hours:

- **An app** counts its live proof replicas and its deployments, so an app that proves
  outside Fleet's proof jobs, such as a container app, still shows its status and
  replicas, with no proof figures. Its figures are its proof jobs': proofs, cycles, success rate
  and mean prove time. It also shows the Ziren release its live proof replicas report,
  their SDK's `ZKM_CIRCUIT_VERSION` (such as `v2.1.0`); an app with no proof replica
  shows none. The release doesn't tell builds of one release apart: an image's
  `io.projectzkm.ziren.revision` label names its commit.
- **A batch** counts its running runs as its replicas. Its figures are its runs':
  succeeded runs, GPU hours, success rate and mean run time.

**Reported proofs.** An app that proves with its own workers, outside Fleet's proof jobs,
can report each proof it made, so the page counts and lists it. Its node entry in
`apps.yaml` names a directory inside one of its writable `volumes`:

```yaml
- name: goat-proof-builder
  volumes: ["/mnt_zkm/data/proof-builder-app"]
  reports: /mnt_zkm/data/proof-builder-app/.fleet/reports
```

A worker writes one JSON file per proof there, named `*.json` (write it under another
name and rename it, so the agent never reads half of it):

```json
{"id": "block-21000000", "program": "reth", "kind": "compressed", "ziren": "v2.0.0",
 "state": "succeeded", "cycles": 812345678, "prove_ms": 41250, "finished_ms": 1765600000000}
```

- `id`: the worker's own id for the proof, unique within the entry; 1-128 of
  `A-Z a-z 0-9 _ . + -`.
- `state`: `succeeded` or `failed`. `kind`: `core`, `compressed`, `groth16`, `plonk` or
  `compress_to_groth16`.
- `program` (optional): the program's name or ELF SHA-256, up to 64 characters; the
  entry's `elf_id` when absent. `ziren` (optional): the Ziren release, up to 32 characters.
- `cycles`, `prove_ms` and `finished_ms` (Unix ms): whole numbers.

The agent sends the oldest 64 files with each heartbeat. The scheduler stores each as a
finished job of the entry's app, once (a report sent again is the same job), and the
agent then deletes the file. It renames a file that is not such a report to `.bad`. The
scheduler stores at most 10,000 reports per app per UTC day; the rest stay on the node
until the next day. A reported job's own page says its app reported it: Fleet never ran
or verified it. The Ziren column also shows the releases the app's reports of
the last 24 hours name.

No machine, node or agent is ever shown, named or counted on its own, nor the GPUs
anything runs on. Jobs share one set
of states: `queued`, `running`, `succeeded`, `failed` and `cancelled` (runs only). A
batch run shows under a pseudonym such as `run-3f9a2c1d0b4e`, never its own id (the
submitter's choice), request, logs or error. The pseudonym is the same across restarts,
keyed with a secret derived from the cluster token. A run that ended without ever
running is not shown.

What anyone can cost the database is capped whatever they ask: an answer is kept 10
seconds, the answers not kept are made at most 2 at once (of the store's 8 connections)
and 10 a second across all callers, and each query runs read-only and is stopped by
Postgres after 5 seconds. Past the cap a caller gets the last answer kept for the same
question, however old, or a 503 with `Retry-After`. The cap is shared, so one caller
can still keep others waiting: limit requests per client at the TLS proxy too.

The Compose file publishes only the API. To serve the explorer, publish its port on
loopback with an override next to `docker-compose.yml`:

```yaml
# docker-compose.override.yml
services:
  scheduler:
    ports:
      - "127.0.0.1:9300:9300"
```

and put a TLS proxy in front of it for the public name (for example
`prover.zkm.io`), forwarding every path to `127.0.0.1:9300`. Expose that port and
nothing else of the scheduler's. The page runs only its own script, plus Cloudflare Web
Analytics' beacon when the name is proxied by Cloudflare with Web Analytics on.

| Path | Answers |
|---|---|
| `/` | The page (with `/app.js`, `/app.css`, `/logo.svg`) |
| `/api/v1/summary` | Totals, all time and the last 24 hours, by app (with the `programs` of its succeeded proofs), by batch and in all |
| `/api/v1/jobs?prover=LABEL&state=STATE&program=PROGRAM&before=CURSOR&limit=N` | The newest jobs, proofs and runs together, each with its `type` and `prover` (`state`: `queued`, `running`, `succeeded`, `failed` or `cancelled`; `program`: one of an app's `programs`, so only proofs; `limit` up to 100); `next` is the next page's `before` |
| `/api/v1/jobs/ID` | One job: a proof by its internal id (`p-…`), a run by its pseudonym (`run-…`) |
| `/api/v1/provers` | The listed apps and batches, with what each runs now and has done, in all and in the last 24 hours |
| `/api/v1/daily?days=N` | Proofs and cycles per UTC day and app, up to 90 days |

## Logs and recovery

Read a replica's or pod's log from anywhere with control-plane access. `fleetctl app
APP` lists the app's replicas, each on its node. The scheduler asks the node in its next
heartbeat, so nothing is stored centrally and the answer takes a moment:

```bash
fleetctl replica logs ethproofs-z4 ethproofs-z4-0 -n 200   # the last 200 lines (default 100, at most 2000)
fleetctl replica logs APP REPLICA --node NODE              # when several of its nodes run that replica
fleetctl replica logs APP REPLICA -f                       # then follow what it writes
fleetctl pod logs APP KEY -f                               # a pod's, the same way
```

It needs read access to the app and changes nothing. An offline node, or one busy for
more than 15 seconds, answers with an error. A reply carries at most 256 KiB, from the
replica's `<entry>-N.node.log` or the pod's `<entry>@<key>.node.log` in the node's log
directory. MCP clients use `fleet_replica_logs` and `fleet_pod_logs`.

When `fleetctl app` shows an app `starting`, DETAIL says why:

- `waiting for capacity`, with what it needs and what its node has free: the start
  is held until it fits, and `app disable` or a smaller `app scale` replaces it;
- `starting on NODE`, once the node has the request;
- `waiting for NODE to report it ready`.

On the node itself:

```bash
tail -f ~/app/fleet/work/logs/node.log               # with the cron watchdog
journalctl -u zkm-fleet-node.service -f              # with a systemd supervisor
tail -f ~/app/fleet/work/logs/ethproofs-v5-gpu-0.node.log   # the EthProofs worker
```

For an offline node, check its supervisor and its logs (`watchdog.log` and `node.log`
with cron, `journalctl -u zkm-fleet-node -u zkm-fleet-shim` with
systemd), the gateway URL, the cluster token and CA trust. For a stalled
app, read its worker or container logs and reporting errors. EthProofs retries failed
blocks: diagnose the error rather than move the cursor ahead.
[Maintenance](maintenance.md#troubleshooting) has more.
