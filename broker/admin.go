package broker

import (
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	stdjson "encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fhmq/hmq/v4/broker/cluster"
	"github.com/fhmq/hmq/v4/broker/packets"
	"go.uber.org/zap"
)

//go:embed admin/index.html admin/admin.css admin/admin.js
var adminFiles embed.FS

const adminHistorySize = 121

type trafficCounter struct {
	qos   [3]atomic.Uint64
	bytes atomic.Uint64
}

type trafficTotals struct {
	Packets      uint64    `json:"packets"`
	PayloadBytes uint64    `json:"payloadBytes"`
	QoS          [3]uint64 `json:"qos"`
}

func (m *trafficCounter) record(p *packets.PublishPacket) {
	if p.Qos <= 2 {
		m.bytes.Add(uint64(len(p.Payload)))
		m.qos[p.Qos].Add(1)
	}
}

func (m *trafficCounter) totals() (s trafficTotals) {
	for i := range m.qos {
		s.QoS[i] = m.qos[i].Load()
		s.Packets += s.QoS[i]
	}
	s.PayloadBytes = m.bytes.Load()
	return s
}

type adminSample struct {
	At       int64  `json:"at"`
	Received uint64 `json:"received"`
	Sent     uint64 `json:"sent"`
}

type adminRuntime struct {
	started  time.Time
	password *[sha256.Size]byte
	received trafficCounter
	sent     trafficCounter
	rejected atomic.Uint64
	mu       sync.Mutex
	history  [adminHistorySize]adminSample
	next     int
	size     int
}

func newAdminRuntime() *adminRuntime {
	m := &adminRuntime{started: time.Now()}
	m.sample(m.started)
	return m
}

func (m *adminRuntime) sample(now time.Time) {
	s := adminSample{now.UnixMilli(), m.received.totals().Packets, m.sent.totals().Packets}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.history[m.next] = s
	m.next = (m.next + 1) % len(m.history)
	m.size = min(m.size+1, len(m.history))
}

func (m *adminRuntime) samples() []adminSample {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]adminSample, m.size)
	start := (m.next - m.size + len(m.history)) % len(m.history)
	n := copy(out, m.history[start:])
	copy(out[n:], m.history[:start])
	return out
}

func validateAdminListen(address, passwordFile string) error {
	if address == "" {
		if passwordFile != "" {
			return errors.New("adminPasswordFile requires adminListen")
		}
		return nil
	}
	host, port, err := net.SplitHostPort(address)
	n, portErr := strconv.ParseUint(port, 10, 16)
	ip := net.ParseIP(host)
	if err != nil || ip == nil || portErr != nil || n == 0 {
		return errors.New("adminListen requires a numeric IP and port, for example 127.0.0.1:8081")
	}
	if !ip.IsLoopback() && passwordFile == "" {
		return errors.New("non-loopback adminListen requires adminPasswordFile")
	}
	return nil
}

func readAdminPassword(path string) ([sha256.Size]byte, error) {
	var empty [sha256.Size]byte
	// Reject devices and pipes; a bad secret must fail startup, not block it.
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return empty, errors.New("adminPasswordFile must be a readable regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return empty, errors.New("adminPasswordFile must be a readable regular file")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1025))
	password := strings.TrimSpace(string(data))
	if err != nil || len(data) > 1024 || len(password) < 16 || strings.ContainsAny(password, "\r\n") {
		return empty, errors.New("adminPasswordFile must contain a single password of at least 16 bytes and at most 1024 bytes")
	}
	return sha256.Sum256([]byte(password)), nil
}

func localAdminHost(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return strings.EqualFold(host, "localhost") || net.ParseIP(strings.Trim(host, "[]")).IsLoopback()
}

func (b *Broker) serveAdmin() {
	l, err := net.Listen("tcp", b.config.AdminListen)
	if err != nil {
		log.Error("admin HTTP listen failed", zap.Error(err))
		return
	}
	if !b.registerListener(l) {
		return
	}
	server := &http.Server{
		Handler: b.trackHTTP(b.adminHandler()), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 64 << 10,
	}
	if !b.registerServer(server) {
		_ = l.Close()
		return
	}
	b.launch(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-ticker.C:
				b.admin.sample(time.Now())
			}
		}
	})
	log.Info("admin dashboard listening", zap.String("address", l.Addr().String()))
	if err := server.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
		log.Error("admin HTTP server failed", zap.Error(err))
	}
}

func (b *Broker) adminHandler() http.Handler {
	mux := http.NewServeMux()
	for _, asset := range []struct{ route, file, mime string }{
		{"/{$}", "index.html", "text/html; charset=utf-8"},
		{"/admin.css", "admin.css", "text/css; charset=utf-8"},
		{"/admin.js", "admin.js", "text/javascript; charset=utf-8"},
	} {
		data, err := adminFiles.ReadFile("admin/" + asset.file)
		if err != nil {
			panic(err) // The files are compile-time resources.
		}
		mux.HandleFunc("GET "+asset.route, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", asset.mime)
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			if r.Method != http.MethodHead {
				_, _ = w.Write(data)
			}
		})
	}
	mux.HandleFunc("GET /api/v1/overview", func(w http.ResponseWriter, _ *http.Request) {
		writeAdminJSON(w, b.adminOverview(time.Now()))
	})
	mux.HandleFunc("GET /api/v1/connections", b.adminConnections)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !localAdminHost(r.Host) {
			http.Error(w, "invalid admin host", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
		if b.admin != nil && b.admin.password != nil {
			user, secret, ok := r.BasicAuth()
			digest := sha256.Sum256([]byte(secret))
			if !ok || user != "admin" || subtle.ConstantTimeCompare(digest[:], b.admin.password[:]) != 1 {
				w.Header().Set("WWW-Authenticate", `Basic realm="HMQ Admin", charset="UTF-8"`)
				http.Error(w, "admin authentication required", http.StatusUnauthorized)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func writeAdminJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = stdjson.NewEncoder(w).Encode(data)
}

type adminOverview struct {
	At              int64          `json:"at"`
	UptimeSeconds   int64          `json:"uptimeSeconds"`
	NodeID          string         `json:"nodeID"`
	Mode            string         `json:"mode"`
	Sockets         int            `json:"sockets"`
	MaxConnections  int            `json:"maxConnections"`
	RejectedSockets uint64         `json:"rejectedSockets"`
	HeapBytes       uint64         `json:"heapBytes"`
	Goroutines      uint64         `json:"goroutines"`
	Received        trafficTotals  `json:"received"`
	Sent            trafficTotals  `json:"sent"`
	History         []adminSample  `json:"history"`
	Capacity        brokerCapacity `json:"capacity"`
	Cluster         cluster.Status `json:"cluster"`
	Quorum          quorumHealth   `json:"quorum"`
	Reliable        reliableHealth `json:"reliable"`
}

func (b *Broker) adminOverview(now time.Time) adminOverview {
	m := b.admin
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/sched/goroutines:goroutines"}}
	metrics.Read(samples)
	b.lifecycleMu.Lock()
	sockets := len(b.connections)
	b.lifecycleMu.Unlock()
	out := adminOverview{
		At: now.UnixMilli(), UptimeSeconds: int64(now.Sub(m.started).Seconds()),
		NodeID: b.config.Cluster.NodeID, Mode: "Standalone", Sockets: sockets, MaxConnections: b.config.MaxConnections,
		HeapBytes: samples[0].Value.Uint64(), Goroutines: samples[1].Value.Uint64(), RejectedSockets: m.rejected.Load(),
		Received: m.received.totals(), Sent: m.sent.totals(), History: m.samples(), Capacity: b.capacity(),
		Cluster: cluster.Status{State: "disabled", Peers: []cluster.PeerStatus{}},
	}
	out.Quorum.State, out.Reliable.State = "disabled", "disabled"
	if b.clusterNode != nil {
		out.Mode, out.Cluster = "Direct cluster", b.clusterNode.Status()
	}
	if b.reliableRuntime != nil {
		out.Mode, out.Reliable = "Reliable cluster", b.reliableRuntime.health()
	}
	if b.quorumRuntime != nil {
		out.Mode, out.Quorum = "Raft quorum", b.quorumRuntime.health()
	}
	return out
}

type adminConnection struct {
	ID       string `json:"id"`
	Protocol string `json:"protocol"`
	Session  string `json:"session"`
	Inflight int64  `json:"inflight"`
	LastSeen int64  `json:"lastSeen"`
}

func (b *Broker) adminConnections(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prefix, after := q.Get("prefix"), q.Get("after")
	const pageSize = 25
	if len(prefix) > 65535 || len(after) > 65535 {
		http.Error(w, "invalid client filter", http.StatusBadRequest)
		return
	}
	ids := make([]string, 0, pageSize+1)
	b.clients.Range(func(key, _ any) bool {
		id := key.(string)
		if id <= after || !strings.HasPrefix(id, prefix) {
			return true
		}
		pos := sort.SearchStrings(ids, id)
		if pos <= pageSize {
			if len(ids) <= pageSize {
				ids = append(ids, "")
			}
			copy(ids[pos+1:], ids[pos:])
			ids[pos] = id
		}
		return true
	})
	out := struct {
		Clients []adminConnection `json:"clients"`
		Next    string            `json:"next,omitempty"`
	}{Clients: make([]adminConnection, 0, pageSize)}
	if len(ids) > pageSize {
		ids = ids[:pageSize]
		out.Next = ids[pageSize-1]
	}
	for _, id := range ids {
		if v, ok := b.clients.Load(id); ok {
			c := v.(*client)
			row := adminConnection{ID: id, Protocol: "MQTT 3", Session: "clean", Inflight: c.inflightCount.Load()}
			if c.mqtt5 != nil {
				row.Protocol = "MQTT 5"
			}
			if c.session != nil && !c.session.CleanSession() {
				row.Session = "memory"
				if b.sessionLog != nil {
					row.Session = "durable"
				}
			}
			c.stateMu.Lock()
			row.LastSeen = c.lastMsgTime
			c.stateMu.Unlock()
			out.Clients = append(out.Clients, row)
		}
	}
	writeAdminJSON(w, out)
}
