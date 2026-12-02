package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	kubernetes := len(os.Args) == 3 && os.Args[2] == "--kubernetes"
	if len(os.Args) != 2 && !kubernetes {
		panic("usage: setup RUNTIME_DIRECTORY [--kubernetes]")
	}
	generate(os.Args[1], "/runtime", kubernetes)
}

func generate(dir, runtimeDir string, kubernetes bool) {
	check(os.MkdirAll(dir, 0755))
	if !kubernetes {
		check(createComposeAdminPassword(dir, 65532, 65532))
	}
	if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
		fmt.Println("existing local credentials preserved")
		return
	}
	write := func(name string, data []byte) {
		path := filepath.Join(dir, name)
		check(os.WriteFile(path, data, 0600))
		if !kubernetes {
			check(os.Chown(path, 65532, 65532))
		}
	}
	host := func(id string) string {
		if kubernetes {
			return "hmq-" + id + "-0.hmq-peer"
		}
		return id
	}
	clusterID := "compose-local"
	if kubernetes {
		clusterID = "kube-hmq"
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "HMQ local evaluation CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(365 * 24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	check(err)
	write("ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	secret := make([]byte, 32)
	_, err = rand.Read(secret)
	check(err)
	for i, id := range []string{"single", "a", "b", "c"} {
		cfg := map[string]any{"host": "0.0.0.0", "port": "1883", "httpPort": "8080", "workerNum": 16, "plugins": map[string]string{"auth": "mock", "bridge": "none"}}
		if id == "single" {
			cfg["experimentalSessionLogPath"] = "/data/sessions.wal"
			cfg["retainedLogPath"] = "/data/retained.wal"
		}
		if id != "single" {
			k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			check(err)
			uri, err := url.Parse("urn:hmq:node:" + id)
			check(err)
			leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(i + 1)), Subject: pkix.Name{CommonName: id}, DNSNames: []string{host(id)}, URIs: []*url.URL{uri}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
			cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, &k.PublicKey, key)
			check(err)
			write(id+".pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}))
			priv, err := x509.MarshalECPrivateKey(k)
			check(err)
			write(id+".key", pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: priv}))
			seeds := []string{}
			peers := map[string]string{}
			for _, peer := range []string{"a", "b", "c"} {
				peers[peer] = host(peer) + ":2993"
				if peer != id {
					seeds = append(seeds, host(peer)+":1993")
				}
			}
			cfg["cluster"] = map[string]any{"nodeID": id, "clusterID": clusterID, "secret": hex.EncodeToString(secret), "listen": host(id) + ":1993", "seeds": seeds, "tls": map[string]string{"certFile": filepath.Join(runtimeDir, id+".pem"), "keyFile": filepath.Join(runtimeDir, id+".key"), "caFile": filepath.Join(runtimeDir, "ca.pem")}, "quorum": map[string]any{"enabled": true, "sessionPersistence": true, "dataDir": "/data/quorum", "listen": host(id) + ":2993", "peers": peers}}
		}
		data, err := json.MarshalIndent(cfg, "", "  ")
		check(err)
		write(id+".json", data)
	}
	write("ready", []byte("local evaluation only\n"))
	fmt.Println("generated isolated local certificates and configuration")
}

func createComposeAdminPassword(dir string, uid, gid int) error {
	dest := filepath.Join(dir, "admin-password")
	if _, err := os.Stat(dest); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".admin-password-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = fmt.Fprintln(f, hex.EncodeToString(data))
	if err == nil && uid >= 0 {
		err = f.Chown(uid, gid)
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Link(f.Name(), dest); !os.IsExist(err) {
		return err
	}
	return nil
}
