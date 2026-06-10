package broker

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// generateTestCert builds a throwaway self-signed certificate valid for
// 127.0.0.1/localhost and returns the server certificate plus a pool that
// trusts it.
func generateTestCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "gofka-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(leaf)

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, pool
}

// TestBrokerClientTLSConnect proves NewBrokerClient applies the supplied TLS
// configuration: a TLS-enabled client completes the handshake against a TLS
// gRPC server it trusts.
func TestBrokerClientTLSConnect(t *testing.T) {
	cert, pool := generateTestCert(t)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})))
	go server.Serve(lis)
	defer server.Stop()

	bc := NewBrokerClient(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	defer bc.Close()

	if err := bc.Connect(lis.Addr().String()); err != nil {
		t.Fatalf("TLS Connect to TLS server failed: %v", err)
	}
}

// TestBrokerClientTLSRejectsPlaintextServer proves the credentials are really
// applied: a TLS-configured client must FAIL to connect to a plaintext gRPC
// endpoint (an insecure client would succeed here, see the control below).
func TestBrokerClientTLSRejectsPlaintextServer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer() // no TLS
	go server.Serve(lis)
	defer server.Stop()

	// Control: nil tlsConfig (insecure) connects fine.
	insecureClient := NewBrokerClient(nil)
	defer insecureClient.Close()
	if err := insecureClient.Connect(lis.Addr().String()); err != nil {
		t.Fatalf("insecure Connect to plaintext server failed: %v", err)
	}

	// TLS client against the same plaintext endpoint must fail the handshake.
	_, pool := generateTestCert(t)
	tlsClient := NewBrokerClient(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	defer tlsClient.Close()
	if err := tlsClient.Connect(lis.Addr().String()); err == nil {
		t.Fatal("TLS Connect to plaintext server unexpectedly succeeded; transport credentials are not being applied")
	}
}
