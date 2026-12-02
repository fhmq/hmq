# Admin dashboard

The embedded, read-only dashboard is disabled by default. Start a standalone
broker with:

```sh
go run . --admin-listen 127.0.0.1:8081
```

Open `http://127.0.0.1:8081/`. When starting with a configuration file, set
`"adminListen": "127.0.0.1:8081"` in that file. This listener is independent
of the existing `httpPort` monitoring API and does not offer disconnect,
publish, or configuration actions.

Use a numeric loopback address, such as `127.0.0.1` or `::1`, for direct local
access. A non-loopback listener requires `adminPasswordFile` in the configuration
or `--admin-password-file <file>`. That enables HTTP Basic authentication with
username `admin`; the file contains a single password of at least 16 bytes and
is read at startup. For remote access, use an authenticated tunnel. Admin uses
plain HTTP and is not a public endpoint.

- [Docker Compose](../deploy/compose/README.md#admin-console) publishes Admin
  on host loopback and generates a random password in the runtime volume.
- [Kubernetes](../deploy/k8s/README.md#admin-console) binds Admin on Pod
  loopback and uses `kubectl port-forward`, with no Admin Service or Ingress.

- **Overview:** client count, socket admission and rejections, uptime, Go
  heap, recent traffic, QoS split, persistent backlog and handshake counts,
  and quota and slow consumer counters.
- **Connections:** connected client IDs, MQTT version, persistent-session
  status, outbound inflight count, and last packet timestamp. Use the client
  ID prefix filter to narrow the list.
- **Cluster:** authenticated peers, reliable delivery health, and (in quorum
  mode) Raft state, leader, delivery cursors, retained history and compaction.

Traffic counters and the two-minute, in-memory trend window are local to each
broker and reset at restart. Received PUBLISH counts validated packets before
authorization and admission, not accepted messages. Sent PUBLISH counts
successful client socket writes, not subscriber acknowledgments. Both include
retransmissions; byte totals count payload bytes, not protocol overhead. The
dashboard never copies topic names, payloads, usernames, or wills into its
metrics. Use each broker's dashboard to see traffic for that node.
