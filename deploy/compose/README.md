# Local Docker Compose deployment

This environment runs the current source build, not a downloaded release image.
It is for local functional and fault-recovery evaluation, not production.
Use a Git checkout or GitHub's source archive for the desired tag. The prebuilt
binary archives include these instructions, but not the complete Go builder source.

## Start

From the repository root, with Docker Engine and Compose available:

```sh
docker compose -f deploy/compose/compose.yaml --profile single --profile cluster up -d --build
docker compose -f deploy/compose/compose.yaml --profile single --profile cluster ps
```

Use only `--profile single` for standalone, or `--profile cluster` for the three
quorum nodes. Run both profiles for the complete test suite below.

| Service | MQTT endpoint | Diagnostic HTTP | Admin |
| --- | --- | --- | --- |
| single | 127.0.0.1:11883 | 127.0.0.1:18080 | [18081](http://127.0.0.1:18081/) |
| a | 127.0.0.1:21883 | 127.0.0.1:28080 | [28081](http://127.0.0.1:28081/) |
| b | 127.0.0.1:31883 | 127.0.0.1:38080 | [38081](http://127.0.0.1:38081/) |
| c | 127.0.0.1:41883 | 127.0.0.1:48080 | [48081](http://127.0.0.1:48081/) |

All published ports bind to loopback. Cluster and Raft ports are internal only.
Each node has its own data volume. The init service generates a local CA, distinct
node certificates with URI SANs, and a random shared secret inside a named volume.
The CA private key is not saved. Certificates and configurations are preserved on
subsequent starts; private files are readable by the broker's UID 65532.
For a deployment created before session persistence was enabled, use a fresh
Compose project instead of reusing its Raft volumes. Set `COMPOSE_PROJECT_NAME`
and, to run alongside another deployment, set `HMQ_{SINGLE,A,B,C}_{MQTT,HTTP,ADMIN}_PORT`
for both Compose and the test runner. `HMQ_COMPOSE_IMAGE` can isolate the image tag.

```sh
curl http://127.0.0.1:28080/api/v1/cluster/quorum
curl http://127.0.0.1:28080/api/v1/cluster
```

## Admin console

Open the Admin link for the node you want to monitor. Log in as `admin` using
the random password stored in the runtime volume. Retrieve it locally with:

```sh
docker compose -f deploy/compose/compose.yaml run --rm --no-deps -T init cat /runtime/admin-password
```

When upgrading an existing Compose project, run the updated initializer once
before recreating the brokers. It adds the password without replacing the
certificates, configuration, or data volumes:

```sh
docker compose -f deploy/compose/compose.yaml run --rm --no-deps init
```

Admin listens on the container network so Docker can forward it, requires
authentication for every request, and is published only on host loopback. Do
not change the published addresses to expose it publicly.

## Functional and cluster tests

```sh
HMQ_COMPOSE_TEST=1 go test -v -count=1 -timeout=10m ./deploy/compose/e2e
```

Without the environment variable these tests skip, so ordinary `go test ./...`
does not stop containers or require Docker. The harness uses `docker-compose` if
available, otherwise `docker compose`. Set `COMPOSE_BIN` to an absolute standalone
Compose executable if needed. Docker context / `DOCKER_HOST` are inherited.

Tests create real host-to-container MQTT connections and exercise:

- Authenticated Admin dashboards on all four nodes, including live standalone
  traffic metrics and rejection of unauthenticated requests.
- Standalone MQTT 3.1.1 QoS0/1/2, wildcard subscriptions and retained replay;
  MQTT 5 Will publication after an abrupt connection close.
- MQTT 5 QoS1, user/content-type property forwarding and mixed-version delivery,
  both standalone and across cluster nodes.
- Cross-node quorum publication through a follower.
- Stopping the leader, re-election, and cross-node delivery afterward.
- Stopping a second node: the remaining node must not positively acknowledge a
  new QoS1 publication. A timeout is an uncertain outcome, not proof of rollback.
- Starting all nodes, then stopping and restarting the complete cluster while
  preserving data volumes; delivery cursor recovery and new publication afterward.
- QoS 2 reconnect with the same Client ID, SIGKILL and single-node restart,
  publisher recovery on a new leader, and subscriber PUBREL recovery after
  restarting all three nodes. Duplicate PUBLISH/PUBREL do not enqueue a second
  delivery. A minority does not acknowledge a pending QoS 2 release.
- MQTT 5 persistent QoS 2 publication resumed on the same broker or another node.

The cluster test deliberately stops and starts services `a`, `b`, and `c` in this
Compose project. Do not run it against an environment serving real users or run
multiple copies against the same deployment. It restores the nodes on completion.

## Stop and reset

```sh
docker compose -f deploy/compose/compose.yaml --profile single --profile cluster down
```

This preserves credentials and durable logs. To deliberately erase **all** local
test credentials and broker state, add `--volumes` to that command. Never remove
only the credential volume while preserving cluster data, or copy one node's
WAL/cursor to another node. Expired certificates require a coordinated local reset.

## Limits

Client MQTT and diagnostics are unauthenticated local evaluation endpoints using
mock authentication. Only internal cluster traffic uses mTLS. The shared read-only
credential volume is convenient for local evaluation, not production key isolation.
Do not expose these ports externally or reuse these certificates/secrets elsewhere.
Single stores sessions in `/data/sessions.wal`; the cluster stores replicated
sessions and publications under each node's `/data/quorum`. Quorum is experimental
and single-partition. Retained, shared subscriptions and wills are not available
in quorum mode. See
[cluster operations](../../conf/cluster.md). This is not multi-host, long-duration
load, network-latency, or power-loss qualification.

See [local validation record](VALIDATION.md) for the actual run and this machine's
isolated Colima context/tool paths.
