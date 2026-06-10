package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/security"
	"google.golang.org/protobuf/proto"
)

const (
	testUser     = "alice"
	testPassword = "s3cret"
)

// generateTestCert creates a self-signed certificate valid for 127.0.0.1 and
// a pool that trusts it.
func generateTestCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "gofka-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// fakeSecureBroker is a minimal in-process replica of the server's SASL
// contract: when requireAuth is set, every connection must successfully
// SASL-authenticate (PLAIN or SCRAM-SHA-256) before any other request, and
// unauthenticated non-SASL requests get a failed SaslAuthenticateResponse
// followed by a closed connection. Once authenticated (or when auth is off)
// it answers MetadataRequests.
type fakeSecureBroker struct {
	t           *testing.T
	listener    net.Listener
	requireAuth bool
	scramCreds  security.ScramCredentials

	mu      sync.Mutex
	stopped bool
}

func newFakeSecureBroker(t *testing.T, tlsConfig *tls.Config, requireAuth bool) *fakeSecureBroker {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if tlsConfig != nil {
		l = tls.NewListener(l, tlsConfig)
	}

	creds, err := security.GenerateScramCredentials(testPassword, 1024)
	if err != nil {
		t.Fatalf("generate scram credentials: %v", err)
	}

	fb := &fakeSecureBroker{
		t:           t,
		listener:    l,
		requireAuth: requireAuth,
		scramCreds:  creds,
	}
	go fb.serve()
	t.Cleanup(fb.Stop)
	return fb
}

func (fb *fakeSecureBroker) Addr() string { return fb.listener.Addr().String() }

func (fb *fakeSecureBroker) Stop() {
	fb.mu.Lock()
	fb.stopped = true
	fb.mu.Unlock()
	fb.listener.Close()
}

func (fb *fakeSecureBroker) lookupScram(username string) (security.ScramCredentials, bool) {
	if username == testUser {
		return fb.scramCreds, true
	}
	return security.ScramCredentials{}, false
}

func (fb *fakeSecureBroker) serve() {
	for {
		conn, err := fb.listener.Accept()
		if err != nil {
			fb.mu.Lock()
			stopped := fb.stopped
			fb.mu.Unlock()
			if stopped {
				return
			}
			continue
		}
		go fb.handle(conn)
	}
}

func (fb *fakeSecureBroker) writeResponse(conn net.Conn, resp *gofkav1.Response) bool {
	buf, err := proto.Marshal(resp)
	if err != nil {
		return false
	}
	if err := binary.Write(conn, binary.BigEndian, uint32(len(buf))); err != nil {
		return false
	}
	_, err = conn.Write(buf)
	return err == nil
}

func saslResponse(resp *gofkav1.SaslAuthenticateResponse) *gofkav1.Response {
	return &gofkav1.Response{
		Value: &gofkav1.Response_SaslAuthenticateResponse{SaslAuthenticateResponse: resp},
	}
}

func (fb *fakeSecureBroker) handle(conn net.Conn) {
	defer conn.Close()

	authenticated := !fb.requireAuth
	var scram *security.ScramServer

	for {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			return
		}
		msgBuf := make([]byte, binary.BigEndian.Uint32(lenBuf))
		if _, err := io.ReadFull(conn, msgBuf); err != nil {
			return
		}

		req := &gofkav1.Request{}
		if err := proto.Unmarshal(msgBuf, req); err != nil {
			return
		}

		saslReq, isSasl := req.Value.(*gofkav1.Request_SaslAuthenticateRequest)

		// The gate: nothing but SaslAuthenticate may pass before auth.
		if !authenticated && !isSasl {
			fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
				Success: false,
				Error:   "authentication required",
			}))
			return // connection closed by deferred Close
		}

		if isSasl {
			r := saslReq.SaslAuthenticateRequest
			switch {
			case r.Mechanism == "SCRAM-SHA-256" && scram == nil:
				// SCRAM round 1: client-first -> server-first challenge.
				conv := security.NewScramConversation(fb.lookupScram)
				serverFirst, err := conv.HandleClientFirst(r.AuthBytes)
				if err != nil {
					fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
						Success: false,
						Error:   "authentication failed",
					}))
					return
				}
				scram = conv
				fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
					Challenge: true,
					AuthBytes: serverFirst,
				}))
			case scram != nil:
				// SCRAM round 2: client-final -> server-final.
				conv := scram
				scram = nil
				serverFinal, _, err := conv.HandleClientFinal(r.AuthBytes)
				if err != nil {
					fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
						Success: false,
						Error:   "authentication failed",
					}))
					return
				}
				authenticated = true
				fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
					Success:   true,
					AuthBytes: serverFinal,
				}))
			case r.Mechanism == "" || r.Mechanism == "PLAIN":
				if r.Username == testUser && r.Password == testPassword {
					authenticated = true
					fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{Success: true}))
				} else {
					fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
						Success: false,
						Error:   "invalid credentials",
					}))
					return
				}
			default:
				fb.writeResponse(conn, saslResponse(&gofkav1.SaslAuthenticateResponse{
					Success: false,
					Error:   "unsupported SASL mechanism",
				}))
				return
			}
			continue
		}

		// Authenticated (or auth disabled): answer metadata requests.
		if _, ok := req.Value.(*gofkav1.Request_MetadataRequest); ok {
			fb.writeResponse(conn, &gofkav1.Response{
				Value: &gofkav1.Response_MetadataResponse{
					MetadataResponse: &gofkav1.MetadataResponse{
						Brokers: []*gofkav1.BrokerMetadata{{Id: "b1", Addr: fb.Addr()}},
					},
				},
			})
			continue
		}
		return
	}
}

// clientTLS builds a client tls.Config trusting the broker's self-signed cert.
func clientTLS(pool *x509.CertPool) *tls.Config {
	return &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
}

func TestClusterClient_PlainOverTLS(t *testing.T) {
	cert, pool := generateTestCert(t)
	fb := newFakeSecureBroker(t, &tls.Config{Certificates: []tls.Certificate{cert}}, true)

	cc := NewClusterClientWithSecurity(fb.Addr(), 5*time.Second, &SecurityConfig{
		TLS:       clientTLS(pool),
		Mechanism: "PLAIN",
		Username:  testUser,
		Password:  testPassword,
	})
	defer cc.Close()

	meta, err := cc.GetMetadata(nil)
	if err != nil {
		t.Fatalf("GetMetadata over TLS+PLAIN failed: %v", err)
	}
	if len(meta.Brokers) != 1 || meta.Brokers[0].Id != "b1" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
}

func TestClusterClient_ScramOverTLS(t *testing.T) {
	cert, pool := generateTestCert(t)
	fb := newFakeSecureBroker(t, &tls.Config{Certificates: []tls.Certificate{cert}}, true)

	cc := NewClusterClientWithSecurity(fb.Addr(), 5*time.Second, &SecurityConfig{
		TLS:       clientTLS(pool),
		Mechanism: "SCRAM-SHA-256",
		Username:  testUser,
		Password:  testPassword,
	})
	defer cc.Close()

	meta, err := cc.GetMetadata(nil)
	if err != nil {
		t.Fatalf("GetMetadata over TLS+SCRAM-SHA-256 failed: %v", err)
	}
	if len(meta.Brokers) != 1 || meta.Brokers[0].Id != "b1" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
}

func TestClusterClient_WrongPassword(t *testing.T) {
	cert, pool := generateTestCert(t)
	fb := newFakeSecureBroker(t, &tls.Config{Certificates: []tls.Certificate{cert}}, true)

	for _, mechanism := range []string{"PLAIN", "SCRAM-SHA-256"} {
		t.Run(mechanism, func(t *testing.T) {
			cc := NewClusterClientWithSecurity(fb.Addr(), 5*time.Second, &SecurityConfig{
				TLS:       clientTLS(pool),
				Mechanism: mechanism,
				Username:  testUser,
				Password:  "wrong-password",
			})
			defer cc.Close()

			_, err := cc.GetMetadata(nil)
			if err == nil {
				t.Fatalf("expected authentication error with wrong password, got nil")
			}
			if !strings.Contains(err.Error(), "authentication") {
				t.Fatalf("expected authentication error, got: %v", err)
			}
		})
	}
}

func TestClusterClient_UnauthenticatedRejected(t *testing.T) {
	// Server requires SASL, client has no SecurityConfig at all (plaintext
	// listener so the TCP connection itself succeeds).
	fb := newFakeSecureBroker(t, nil, true)

	cc := NewClusterClient(fb.Addr(), 5*time.Second)
	defer cc.Close()

	_, err := cc.GetMetadata(nil)
	if err == nil {
		t.Fatalf("expected error when server requires auth and client sends none, got nil")
	}
}

func TestClusterClient_PlaintextNoAuthRegression(t *testing.T) {
	// No TLS, no auth on either side: must behave exactly like before.
	fb := newFakeSecureBroker(t, nil, false)

	cc := NewClusterClient(fb.Addr(), 5*time.Second)
	defer cc.Close()

	meta, err := cc.GetMetadata(nil)
	if err != nil {
		t.Fatalf("plaintext GetMetadata failed: %v", err)
	}
	if len(meta.Brokers) != 1 || meta.Brokers[0].Id != "b1" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
}
