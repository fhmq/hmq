package main

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/fhmq/hmq/v4/broker"
)

func TestKubernetesIdentities(t *testing.T) {
	dir := t.TempDir()
	generate(dir, dir, true)
	if _, err := os.Stat(filepath.Join(dir, "admin-password")); !os.IsNotExist(err) {
		t.Fatal("Kubernetes should use pod loopback, not a Compose password")
	}
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatalf("invalid CA: %v", err)
	}
	members := []string{"a", "b", "c"}
	var secret string
	for _, id := range members {
		cfg, err := broker.ConfigureConfig([]string{"--config", filepath.Join(dir, id+".json")})
		if err != nil {
			t.Fatalf("member %s: %v", id, err)
		}
		c := cfg.Cluster
		host := "hmq-" + id + "-0.hmq-peer"
		if c.NodeID != id || c.Listen != host+":1993" || c.Quorum.Listen != host+":2993" ||
			!c.Quorum.Enabled || !c.Quorum.SessionPersistence || c.Quorum.DataDir != "/data/quorum" ||
			len(c.Quorum.Peers) != 3 || len(c.Seeds) != 2 {
			t.Fatalf("incorrect configuration for member %s", id)
		}
		for _, peer := range members {
			h := "hmq-" + peer + "-0.hmq-peer"
			if c.Quorum.Peers[peer] != h+":2993" ||
				(slices.Contains(c.Seeds, net.JoinHostPort(h, "1993")) != (peer != id)) {
				t.Fatalf("member %s has incorrect address for %s", id, peer)
			}
		}
		if secret == "" {
			secret = c.Secret
		}
		if c.Secret != secret || len(secret) != 64 {
			t.Fatal("missing or mismatched cluster secret")
		}
		leaf, err := tls.LoadX509KeyPair(filepath.Join(dir, id+".pem"), filepath.Join(dir, id+".key"))
		if err != nil {
			t.Fatal(err)
		}
		if len(leaf.Leaf.URIs) != 1 || leaf.Leaf.URIs[0].String() != "urn:hmq:node:"+id {
			t.Fatalf("incorrect certificate identity for %s", id)
		}
		for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
			if _, err := leaf.Leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: host, KeyUsages: []x509.ExtKeyUsage{usage}}); err != nil {
				t.Fatalf("member %s certificate: %v", id, err)
			}
		}
	}
}

func TestComposeAdminPasswordKeepsExistingValue(t *testing.T) {
	dir := t.TempDir()
	if err := createComposeAdminPassword(dir, -1, -1); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "admin-password")
	original, err := os.ReadFile(path)
	if err != nil || len(original) != 65 {
		t.Fatal("invalid generated password")
	}
	if err := createComposeAdminPassword(dir, -1, -1); err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(path)
	if err != nil || string(again) != string(original) {
		t.Fatal("password rotation on restart")
	}
}
