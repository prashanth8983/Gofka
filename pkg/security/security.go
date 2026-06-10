// Package security provides TLS configuration loading and SASL/PLAIN
// authentication with simple per-user ACLs for the Gofka broker.
package security

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
)

// TLSOptions describes the certificate material for one side of a
// connection.
type TLSOptions struct {
	CertFile string
	KeyFile  string
	CAFile   string
	// RequireClientCert enables mutual TLS on the server side.
	RequireClientCert bool
}

// Enabled reports whether TLS is configured at all.
func (o TLSOptions) Enabled() bool {
	return o.CertFile != "" || o.KeyFile != ""
}

// ServerConfig builds a *tls.Config for listeners.
func (o TLSOptions) ServerConfig() (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load server certificate: %w", err)
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if o.CAFile != "" {
		pool, err := loadCertPool(o.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		if o.RequireClientCert {
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}
	return cfg, nil
}

// ClientConfig builds a *tls.Config for dialing brokers.
func (o TLSOptions) ClientConfig() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if o.CAFile != "" {
		pool, err := loadCertPool(o.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	if o.CertFile != "" && o.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func loadCertPool(caFile string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("failed to read CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no certificates found in %s", caFile)
	}
	return pool, nil
}

// Operation is an ACL-controlled action.
type Operation string

const (
	OpProduce Operation = "produce"
	OpConsume Operation = "consume"
	OpAdmin   Operation = "admin" // topic creation, group administration
)

// userEntry is one record in the users file.
//
// PasswordSHA256 is the hex SHA-256 of the password, used for SASL/PLAIN.
// ScramSHA256 optionally holds SCRAM-SHA-256 verifier material (see
// GenerateScramCredentials); a user may have either or both credential forms.
// Acls entries take the form "<operation>:<topic-pattern>", where the pattern
// is either an exact topic name, a "prefix*" glob, or "*". An empty ACL list
// denies everything; the special entry "*:*" grants everything.
type userEntry struct {
	PasswordSHA256 string            `json:"password_sha256,omitempty"`
	ScramSHA256    *ScramCredentials `json:"scram_sha256,omitempty"`
	Acls           []string          `json:"acls"`
}

// Authenticator validates SASL/PLAIN credentials and answers ACL queries.
// It is safe for concurrent use; Reload swaps the user set atomically.
type Authenticator struct {
	mu    sync.RWMutex
	path  string
	users map[string]userEntry
}

// LoadAuthenticator reads a users JSON file:
//
//	{
//	  "alice": {"password_sha256": "<hex>", "acls": ["produce:orders", "consume:*"]},
//	  "admin": {"password_sha256": "<hex>", "acls": ["*:*"]},
//	  "bob": {
//	    "scram_sha256": {"salt": "<b64>", "stored_key": "<b64>", "server_key": "<b64>", "iterations": 4096},
//	    "acls": ["consume:orders"]
//	  }
//	}
//
// Each user may carry password_sha256 (SASL/PLAIN), scram_sha256
// (SCRAM-SHA-256), or both.
func LoadAuthenticator(path string) (*Authenticator, error) {
	a := &Authenticator{path: path}
	if err := a.Reload(); err != nil {
		return nil, err
	}
	return a, nil
}

// Reload re-reads the users file.
func (a *Authenticator) Reload() error {
	data, err := os.ReadFile(a.path)
	if err != nil {
		return fmt.Errorf("failed to read users file: %w", err)
	}
	users := make(map[string]userEntry)
	if err := json.Unmarshal(data, &users); err != nil {
		return fmt.Errorf("failed to parse users file: %w", err)
	}
	a.mu.Lock()
	a.users = users
	a.mu.Unlock()
	return nil
}

// Authenticate verifies a username/password pair in constant time.
func (a *Authenticator) Authenticate(username, password string) bool {
	a.mu.RLock()
	entry, ok := a.users[username]
	a.mu.RUnlock()
	if !ok {
		// Burn a comparison anyway so missing users are not distinguishable
		// by timing.
		subtle.ConstantTimeCompare([]byte(password), []byte(password))
		return false
	}
	sum := sha256.Sum256([]byte(password))
	given := hex.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(given), []byte(strings.ToLower(entry.PasswordSHA256))) == 1
}

// LookupScram returns the stored SCRAM-SHA-256 credentials for a user, if
// the user exists and has SCRAM credentials configured. It has the exact
// signature expected by NewScramConversation:
//
//	conv := security.NewScramConversation(auth.LookupScram)
func (a *Authenticator) LookupScram(username string) (ScramCredentials, bool) {
	a.mu.RLock()
	entry, ok := a.users[username]
	a.mu.RUnlock()
	if !ok || entry.ScramSHA256 == nil {
		return ScramCredentials{}, false
	}
	return *entry.ScramSHA256, true
}

// Authorize reports whether the user may perform op on topic.
func (a *Authenticator) Authorize(username string, op Operation, topic string) bool {
	a.mu.RLock()
	entry, ok := a.users[username]
	a.mu.RUnlock()
	if !ok {
		return false
	}
	for _, acl := range entry.Acls {
		parts := strings.SplitN(acl, ":", 2)
		if len(parts) != 2 {
			continue
		}
		if !matchACLPart(parts[0], string(op)) {
			continue
		}
		if matchACLPart(parts[1], topic) {
			return true
		}
	}
	return false
}

// matchACLPart matches an ACL pattern against a value: exact, "*", or a
// trailing-star prefix glob ("orders-*").
func matchACLPart(pattern, value string) bool {
	if pattern == "*" || pattern == value {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(value, strings.TrimSuffix(pattern, "*"))
	}
	return false
}

// HashPassword returns the hex SHA-256 of a password, for generating users
// file entries.
func HashPassword(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:])
}
