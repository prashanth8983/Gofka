// Connection security for Gofka clients: TLS wrapping and the SASL
// authentication handshake (PLAIN or SCRAM-SHA-256) that the broker requires
// as the first request on every connection when auth is enabled.
//
// All client connection paths (ClusterClient.Connect, the producer's direct
// partition-leader connections, and the consumer's per-partition connections)
// dial through dialBroker so that TLS and SASL apply uniformly.
package client

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/security"
	"google.golang.org/protobuf/proto"
)

// SecurityConfig describes how client connections to brokers are secured.
// A nil *SecurityConfig (or the zero value) means plain TCP with no
// authentication — exactly the historical behavior.
type SecurityConfig struct {
	// TLS, when non-nil, makes every broker connection a TLS connection
	// using this configuration. Nil means plaintext TCP.
	TLS *tls.Config
	// Mechanism selects the SASL mechanism: "" (no authentication),
	// "PLAIN", or "SCRAM-SHA-256".
	Mechanism string
	// Username and Password are the SASL credentials.
	Username string
	Password string
}

// TLSFromFiles builds a client *tls.Config from PEM files. caFile sets the
// root CA pool used to verify the broker; certFile/keyFile optionally supply
// a client certificate for mutual TLS. Any of the paths may be empty.
func TLSFromFiles(caFile, certFile, keyFile string) (*tls.Config, error) {
	return security.TLSOptions{
		CAFile:   caFile,
		CertFile: certFile,
		KeyFile:  keyFile,
	}.ClientConfig()
}

// writeFrame marshals a request and writes it length-prefixed (4-byte
// big-endian length, then the protobuf payload).
func writeFrame(conn net.Conn, req *gofkav1.Request, timeout time.Duration) error {
	buf, err := proto.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}
	conn.SetWriteDeadline(time.Now().Add(timeout))
	if err := binary.Write(conn, binary.BigEndian, uint32(len(buf))); err != nil {
		return fmt.Errorf("failed to write request length: %w", err)
	}
	if _, err := conn.Write(buf); err != nil {
		return fmt.Errorf("failed to write request: %w", err)
	}
	return nil
}

// readFrame reads one length-prefixed response and unmarshals it.
func readFrame(conn net.Conn, timeout time.Duration) (*gofkav1.Response, error) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return nil, fmt.Errorf("failed to read response length: %w", err)
	}
	respBuf := make([]byte, binary.BigEndian.Uint32(lenBuf))
	if _, err := io.ReadFull(conn, respBuf); err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}
	resp := &gofkav1.Response{}
	if err := proto.Unmarshal(respBuf, resp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}
	return resp, nil
}

// saslRoundTrip sends one SaslAuthenticateRequest and reads the matching
// SaslAuthenticateResponse.
func saslRoundTrip(conn net.Conn, timeout time.Duration, req *gofkav1.SaslAuthenticateRequest) (*gofkav1.SaslAuthenticateResponse, error) {
	wrapped := &gofkav1.Request{
		Value: &gofkav1.Request_SaslAuthenticateRequest{SaslAuthenticateRequest: req},
	}
	if err := writeFrame(conn, wrapped, timeout); err != nil {
		return nil, err
	}
	resp, err := readFrame(conn, timeout)
	if err != nil {
		return nil, err
	}
	saslResp, ok := resp.Value.(*gofkav1.Response_SaslAuthenticateResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type during SASL handshake: %T", resp.Value)
	}
	return saslResp.SaslAuthenticateResponse, nil
}

// authenticateConn runs the SASL handshake for sec.Mechanism on an
// already-established connection. The broker requires this to be the first
// traffic on the connection when authentication is enabled.
func authenticateConn(conn net.Conn, timeout time.Duration, sec *SecurityConfig) error {
	switch sec.Mechanism {
	case "PLAIN":
		resp, err := saslRoundTrip(conn, timeout, &gofkav1.SaslAuthenticateRequest{
			Mechanism: "PLAIN",
			Username:  sec.Username,
			Password:  sec.Password,
		})
		if err != nil {
			return fmt.Errorf("SASL/PLAIN handshake failed: %w", err)
		}
		if !resp.Success {
			return fmt.Errorf("SASL/PLAIN authentication rejected: %s", resp.Error)
		}
		return nil

	case "SCRAM-SHA-256":
		// Fresh single-use conversation per attempt.
		sc := security.NewScramClient(sec.Username, sec.Password)
		clientFirst, err := sc.ClientFirst()
		if err != nil {
			return fmt.Errorf("SCRAM-SHA-256 handshake failed: %w", err)
		}
		resp, err := saslRoundTrip(conn, timeout, &gofkav1.SaslAuthenticateRequest{
			Mechanism: "SCRAM-SHA-256",
			AuthBytes: clientFirst,
		})
		if err != nil {
			return fmt.Errorf("SCRAM-SHA-256 handshake failed: %w", err)
		}
		if !resp.Challenge {
			if resp.Error != "" {
				return fmt.Errorf("SCRAM-SHA-256 authentication rejected: %s", resp.Error)
			}
			return fmt.Errorf("SCRAM-SHA-256 handshake failed: server did not return a challenge")
		}
		clientFinal, err := sc.HandleServerFirst(resp.AuthBytes)
		if err != nil {
			return fmt.Errorf("SCRAM-SHA-256 handshake failed: %w", err)
		}
		resp, err = saslRoundTrip(conn, timeout, &gofkav1.SaslAuthenticateRequest{
			Mechanism: "SCRAM-SHA-256",
			AuthBytes: clientFinal,
		})
		if err != nil {
			return fmt.Errorf("SCRAM-SHA-256 handshake failed: %w", err)
		}
		if !resp.Success {
			return fmt.Errorf("SCRAM-SHA-256 authentication rejected: %s", resp.Error)
		}
		// Mutual authentication: the server must prove knowledge of the
		// credentials too.
		if err := sc.VerifyServerFinal(resp.AuthBytes); err != nil {
			return fmt.Errorf("server failed SCRAM verification: %w", err)
		}
		return nil

	default:
		return fmt.Errorf("unsupported SASL mechanism %q", sec.Mechanism)
	}
}

// dialBroker establishes a connection to a broker according to sec: plain
// TCP or TLS, followed by the SASL handshake when a mechanism is configured.
// A nil or zero-value sec behaves exactly like net.DialTimeout("tcp", ...).
// On any authentication failure the connection is closed and an error
// returned.
func dialBroker(addr string, timeout time.Duration, sec *SecurityConfig) (net.Conn, error) {
	var (
		conn net.Conn
		err  error
	)
	if sec != nil && sec.TLS != nil {
		dialer := &net.Dialer{Timeout: timeout}
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, sec.TLS)
	} else {
		conn, err = net.DialTimeout("tcp", addr, timeout)
	}
	if err != nil {
		return nil, err
	}

	if sec != nil && sec.Mechanism != "" {
		if err := authenticateConn(conn, timeout, sec); err != nil {
			conn.Close()
			return nil, fmt.Errorf("authentication with broker %s failed: %w", addr, err)
		}
	}
	return conn, nil
}
