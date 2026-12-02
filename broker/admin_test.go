package broker

import (
	stdjson "encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fhmq/hmq/v4/broker/packets"
)

func TestAdminPasswordAndConfigOverrides(t *testing.T) {
	const password = "admin-test-password-12345"
	dir := t.TempDir()
	cfgPath, passPath := filepath.Join(dir, "hmq.json"), filepath.Join(dir, "admin-password")
	if err := os.WriteFile(cfgPath, []byte(`{"port":"11883"}`), 0600); err != nil {
		t.Fatal(err)
	}
	config, err := ConfigureConfig([]string{"--config", cfgPath, "--admin-listen", "0.0.0.0:8081", "--admin-password-file", passPath})
	if err != nil || config.AdminListen != "0.0.0.0:8081" || config.Port != "11883" {
		t.Fatalf("config override failed: %v", err)
	}
	if _, err := NewBroker(config); err == nil {
		t.Fatal("enabled admin with a missing password")
	}
	if err := os.WriteFile(passPath, []byte(password+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	b, err := NewBroker(config)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	h := b.adminHandler()
	for _, path := range []string{"/", "/admin.js", "/api/v1/overview", "/api/v1/connections"} {
		for _, secret := range []string{"", "wrong-password", password} {
			w := httptest.NewRecorder()
			r := httptest.NewRequest("GET", "http://127.0.0.1:8081"+path, nil)
			if secret != "" {
				r.SetBasicAuth("admin", secret)
			}
			h.ServeHTTP(w, r)
			if secret == password && w.Code != http.StatusOK ||
				secret != password && (w.Code != http.StatusUnauthorized || w.Header().Get("WWW-Authenticate") == "") ||
				strings.Contains(w.Body.String(), password) {
				t.Fatalf("unexpected authentication response for %s: %d", path, w.Code)
			}
		}
	}
}

func adminRequest(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, "http://127.0.0.1:8081"+path, nil))
	return w
}

func TestAdminLoopbackReadOnly(t *testing.T) {
	for _, address := range []string{"0.0.0.0:8081", ":8081", "localhost:8081", "[::]:8081", "127.0.0.1:0", "127.0.0.1:70000"} {
		if b, err := NewBroker(&Config{AdminListen: address, Worker: 1}); err == nil {
			b.Close()
			t.Fatalf("accepted %s", address)
		}
	}
	for _, address := range []string{"", "127.0.0.1:8081", "[::1]:8082"} {
		b, err := NewBroker(&Config{AdminListen: address, Worker: 1})
		if err != nil {
			t.Fatal(err)
		}
		if (b.admin == nil) != (address == "") {
			t.Fatalf("admin enablement does not match %q", address)
		}
		b.Close()
	}
	config, err := ConfigureConfig([]string{"--admin-listen", "127.0.0.1:8081"})
	if err != nil || config.AdminListen != "127.0.0.1:8081" {
		t.Fatalf("admin flag: %+v, %v", config, err)
	}
	h := (&Broker{}).adminHandler()
	for _, path := range []string{"/", "/admin.css", "/admin.js"} {
		r := adminRequest(t, h, "GET", path)
		if r.Code != 200 || r.Body.Len() == 0 || r.Header().Get("Cache-Control") != "no-store" ||
			!strings.Contains(r.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") {
			t.Fatalf("static asset %s: %d, %v", path, r.Code, r.Header())
		}
	}
	r := adminRequest(t, h, "DELETE", "/api/v1/connections")
	if r.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected read-only API, got %d", r.Code)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "http://not-local.example/api/v1/overview", nil))
	if w.Code != http.StatusForbidden {
		t.Fatalf("nonlocal Host reached API: %d", w.Code)
	}
}

func TestAdminMQTTTrafficAndConnectionPrivacy(t *testing.T) {
	b, err := NewBroker(&Config{AdminListen: "127.0.0.1:8081", Worker: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	connect := func(id string) net.Conn {
		t.Helper()
		server, peer := net.Pipe()
		t.Cleanup(func() { _ = peer.Close() })
		go func() { _ = b.handleConnection(CLIENT, server) }()
		_ = peer.SetDeadline(time.Now().Add(4 * time.Second))
		p := packets.NewControlPacket(packets.Connect).(*packets.ConnectPacket)
		p.ProtocolName, p.ProtocolVersion, p.ClientIdentifier, p.CleanSession = "MQTT", 4, id, true
		p.UsernameFlag, p.Username = true, "private-user"
		p.WillFlag, p.WillTopic, p.WillMessage = true, "private-topic", []byte("private-will")
		if err := p.Write(peer); err != nil {
			t.Fatal(err)
		}
		if _, err := packets.ReadPacket(peer); err != nil {
			t.Fatal(err)
		}
		return peer
	}
	sub := connect("sub-admin")
	defer sub.Close()
	pub := connect("pub-admin")
	defer pub.Close()
	legacyLoadSubscribe(t, sub, "admin/demo", 1)
	p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	p.TopicName, p.Payload, p.Qos, p.MessageID = "admin/demo", []byte("private-payload"), 1, 1
	if err := p.Write(pub); err != nil {
		t.Fatal(err)
	}
	if _, err := packets.ReadPacket(sub); err != nil {
		t.Fatal(err)
	}
	if _, err := packets.ReadPacket(pub); err != nil {
		t.Fatal(err)
	}
	b.admin.sample(time.Now())
	h := b.adminHandler()
	r := adminRequest(t, h, "GET", "/api/v1/overview")
	var status adminOverview
	if err := stdjson.Unmarshal(r.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	want := trafficTotals{Packets: 1, PayloadBytes: uint64(len(p.Payload)), QoS: [3]uint64{0, 1, 0}}
	if status.Received != want || status.Sent != want || status.Capacity.ConnectedClients != 2 || len(status.History) != 2 {
		t.Fatalf("incorrect MQTT metrics: %+v", status)
	}
	connections := adminRequest(t, h, "GET", "/api/v1/connections?prefix=sub")
	for _, raw := range []string{connections.Body.String(), r.Body.String()} {
		if strings.Contains(raw, "private-") || strings.Contains(raw, p.TopicName) {
			t.Fatalf("admin leaked MQTT data: %s", raw)
		}
	}
	if !strings.Contains(connections.Body.String(), "sub-admin") || strings.Contains(connections.Body.String(), "pub-admin") {
		t.Fatalf("filter did not narrow clients: %s", connections.Body.String())
	}
}

func TestAdminBoundedHistoryAndConnectionPages(t *testing.T) {
	b := &Broker{admin: newAdminRuntime()}
	for i := range adminHistorySize + 10 {
		b.admin.sample(b.admin.started.Add(time.Duration(i+1) * time.Second))
	}
	history := b.admin.samples()
	if len(history) != adminHistorySize || history[0].At != b.admin.started.Add(11*time.Second).UnixMilli() || history[len(history)-1].At <= history[0].At {
		t.Fatalf("incorrect history after wrap: %+v", history)
	}
	for i := 53; i >= 1; i-- {
		b.clients.Store(fmt.Sprintf("client-%02d", i), &client{})
	}
	h := b.adminHandler()
	for _, tc := range []struct {
		after, first, next string
		len                int
	}{
		{"", "client-01", "client-25", 25},
		{"client-25", "client-26", "client-50", 25},
		{"client-50", "client-51", "", 3},
	} {
		r := adminRequest(t, h, "GET", "/api/v1/connections?after="+tc.after)
		var page struct {
			Clients []adminConnection
			Next    string
		}
		if err := stdjson.Unmarshal(r.Body.Bytes(), &page); err != nil || len(page.Clients) != tc.len || page.Clients[0].ID != tc.first || page.Next != tc.next {
			t.Fatalf("after %q: %+v, %v", tc.after, page, err)
		}
	}
}
