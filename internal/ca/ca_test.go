package ca

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"testing"
)

func TestLoadOrCreateAndTLSHandshake(t *testing.T) {
	dir := t.TempDir()

	auth1, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("LoadOrCreate: %v", err)
	}

	fi, err := os.Stat(auth1.KeyPath())
	if err != nil {
		t.Fatalf("stat key: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 on rootCA-key.pem, got %o", fi.Mode().Perm())
	}

	// Verify ca-bundle.pem combines system root CAs + agt Root CA so SSL_CERT_FILE
	// never breaks non-MITM passthrough TLS hosts (e.g., cloudcode-pa.googleapis.com).
	bundleBytes, err := os.ReadFile(auth1.BundlePath())
	if err != nil {
		t.Fatalf("read ca-bundle.pem: %v", err)
	}
	if !bytes.Contains(bundleBytes, auth1.RootPEM()) {
		t.Fatalf("ca-bundle.pem missing agt Root CA")
	}
	certCount := 0
	rest := bundleBytes
	for {
		var blk *pem.Block
		blk, rest = pem.Decode(rest)
		if blk == nil {
			break
		}
		if blk.Type == "CERTIFICATE" {
			certCount++
		}
	}
	if certCount < 10 {
		t.Fatalf("expected ca-bundle.pem to contain system roots + agt CA (>10 certs), got %d", certCount)
	}
	bundlePool := x509.NewCertPool()
	if !bundlePool.AppendCertsFromPEM(bundleBytes) {
		t.Fatalf("AppendCertsFromPEM failed on ca-bundle.pem")
	}
	leaf, err := auth1.LeafCert("api.anthropic.com")
	if err != nil {
		t.Fatalf("LeafCert: %v", err)
	}
	if _, err := leaf.Leaf.Verify(x509.VerifyOptions{DNSName: "api.anthropic.com", Roots: bundlePool}); err != nil {
		t.Fatalf("leaf verify against ca-bundle.pem failed: %v", err)
	}

	// Reload from disk and verify identity matches
	auth2, err := LoadOrCreate(dir)
	if err != nil {
		t.Fatalf("reload CA: %v", err)
	}
	if string(auth1.RootPEM()) != string(auth2.RootPEM()) {
		t.Fatalf("reloaded CA PEM mismatch")
	}

	// Verify real TLS handshake with SNI + ALPN h2 against CertPool
	ln, err := tls.Listen("tcp", "127.0.0.1:0", auth2.TLSConfigForHost("api.anthropic.com"))
	if err != nil {
		t.Fatalf("tls listen: %v", err)
	}
	defer ln.Close()

	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		if err := tc.Handshake(); err != nil {
			errCh <- err
			return
		}
		_, err = tc.Write([]byte("ok"))
		errCh <- err
	}()

	clientConn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
		ServerName: "api.anthropic.com",
		RootCAs:    auth2.CertPool(),
		NextProtos: []string{"h2", "http/1.1"},
	})
	if err != nil {
		t.Fatalf("tls dial failed: %v", err)
	}
	defer clientConn.Close()

	if proto := clientConn.ConnectionState().NegotiatedProtocol; proto != "h2" {
		t.Fatalf("expected ALPN h2, got %q", proto)
	}

	buf := make([]byte, 2)
	if _, err := net.Conn(clientConn).Read(buf); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if string(buf) != "ok" {
		t.Fatalf("unexpected payload %q", string(buf))
	}
	if err := <-errCh; err != nil {
		t.Fatalf("server err: %v", err)
	}
}
