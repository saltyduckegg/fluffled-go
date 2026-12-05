package tlsutil

import (
	"crypto/tls"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// A listener that requires mTLS can be joined when the dialer presents the
// configured client certificate and pin.
func TestMTLSClientCertificate(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	cert, err := LoadOrCreate(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := ServerConfig(cert, certPath)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		if err := tc.Handshake(); err != nil {
			done <- err
			return
		}
		buf := make([]byte, 1)
		if _, err := io.ReadFull(tc, buf); err != nil {
			done <- err
			return
		}
		_, err = tc.Write([]byte("ok"))
		done <- err
	}()

	clientCfg, err := ClientConfigWithCert(Fingerprint(cert), certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", ln.Addr().String(), clientCfg)
	if err != nil {
		t.Fatalf("mTLS dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "ok" {
		t.Fatalf("reply = %q", buf)
	}
	if err := <-done; err != nil {
		t.Fatalf("server handshake: %v", err)
	}
}

func TestClientConfigWithCertRequiresBothPaths(t *testing.T) {
	if _, err := ClientConfigWithCert("", "cert.pem", ""); err == nil {
		t.Fatal("a client certificate without a key was accepted")
	}
}

// A client without a certificate is rejected by a listener that requires one.
func TestMTLSRejectsClientWithoutCertificate(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	cert, err := LoadOrCreate(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := ServerConfig(cert, certPath)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", serverCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		tc := conn.(*tls.Conn)
		err = tc.Handshake()
		serverErr <- err
		_ = conn.Close()
	}()

	clientCfg := ClientConfig(Fingerprint(cert))
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", ln.Addr().String(), clientCfg)
	if err == nil {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 1)
		if _, rerr := conn.Read(buf); rerr == nil {
			_ = conn.Close()
			t.Fatal("a dialer without a client certificate was accepted by an mTLS listener")
		}
		_ = conn.Close()
	}
	if serr := <-serverErr; serr == nil {
		t.Fatal("the mTLS server completed a handshake without a client certificate")
	}
}
