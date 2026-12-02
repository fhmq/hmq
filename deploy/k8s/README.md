# Kubernetes deployment

These manifests deploy the current source build, including QoS 2 persistence.
They replace the old examples in the parent directory for new deployments.
Use a namespace dedicated to this deployment and a default StorageClass that
provides writable ReadWriteOnce volumes and honors the Pod's fsGroup.

Build the image from the repository root:

```sh
docker build -t hmq:local .
```

Make `hmq:local` available to every Kubernetes node (e.g. `kind load docker-image
hmq:local` for kind). For a registry, push the source-built image there and
replace `image: hmq:local` in the relevant manifest with the registry reference.
Do not substitute an older release image that lacks quorum session persistence.

## Standalone

```sh
kubectl create namespace hmq
kubectl -n hmq apply -f deploy/k8s/standalone.yaml
kubectl -n hmq rollout status statefulset/hmq-single
kubectl -n hmq port-forward svc/hmq-single 11883:1883
```

MQTT is available locally at `127.0.0.1:11883` while port-forwarding. The broker
stores sessions and retained messages in the claim `data-hmq-single-0`.

## Three-node quorum

Run the following once for a fresh cluster. The renderer emits Secrets with
real private keys and configuration; keep the output private and out of Git.

```sh
kubectl create namespace hmq
umask 077
sh deploy/k8s/render-secrets.sh > hmq-identities.yaml
# Run the next command only if rendering succeeded. Use create, not apply,
# to prevent accidentally replacing credentials on an existing cluster.
kubectl -n hmq create -f hmq-identities.yaml
kubectl -n hmq apply -f deploy/k8s/quorum.yaml
kubectl -n hmq wait --for=condition=Ready pod -l app.kubernetes.io/instance=hmq-quorum --timeout=180s
kubectl -n hmq port-forward svc/hmq-quorum 21883:1883
```

The fixed members `a`, `b`, `c` have stable addresses such as
`hmq-a-0.hmq-peer`, using same-namespace DNS search. The headless peer Service
publishes addresses before readiness so each broker can bind its own Pod
IP and contact peers while bootstrapping. Startup can retry while DNS converges.
Each member mounts only its own Secret and has its own claim under
`data-hmq-{a,b,c}-0`; the Raft data directory inside the Pod is `/data/quorum`.
Peer traffic on TCP 1993 and 2993 uses mTLS. The client Service exposes only
TCP 1883 inside the cluster.

Check election status with `kubectl -n hmq port-forward pod/hmq-a-0 28080:8080`
and GET `http://127.0.0.1:28080/api/v1/cluster/quorum`. TCP readiness means the
MQTT listener is up, not that a majority is available. A Service port-forward
selects one Pod and must be re-established if that Pod is removed. For actual
client failover, run a client against the Service DNS from inside the cluster
and reconnect with the same Client ID and a persistent session.

Keep member names, peer addresses and claims stable. Do not scale these
StatefulSets or copy a member's volume to another member. The disruption budget
covers voluntary evictions only; for updates, apply the manifest, then replace
one Pod at a time and wait for it to rejoin before replacing the next. Schedule
members on separate worker nodes for node-level fault tolerance. Reusing the
generated YAML preserves credentials; regenerating it is not certificate
rotation. The generated certificates are valid for one year.

Deleting the StatefulSets does not delete their claims by default. Do not
delete the namespace or PVCs unless intentionally discarding the data.
Both examples use mock client authentication and plaintext MQTT. Keep them
private; configure real authentication and client TLS before exposing them.
Quorum restrictions are documented in [cluster operations](../../conf/cluster.md).

## Admin console

The dashboard listens only on the Pod's loopback interface. It is not exposed
through a Service or Ingress. Use an account with Kubernetes RBAC permission
to port-forward to the Pod:

```sh
# Standalone
kubectl -n hmq port-forward --address 127.0.0.1 pod/hmq-single-0 18081:8081
# Node a of the quorum cluster; use hmq-b-0 or hmq-c-0 for other members
kubectl -n hmq port-forward --address 127.0.0.1 pod/hmq-a-0 28081:8081
```

Open [standalone Admin](http://127.0.0.1:18081/) or
[node a Admin](http://127.0.0.1:28081/) while its forward is running.
The dashboard is read-only: [metric definitions](../../conf/admin.md).
