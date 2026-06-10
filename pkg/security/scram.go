// SCRAM-SHA-256 (RFC 5802 / RFC 7677) server- and client-side conversation
// state machines, plus credential generation for the users file.
//
// Wire framing is owned by the transport layer; this file only deals with the
// RFC 5802 message payloads (client-first-message, server-first-message,
// client-final-message, server-final-message) carried in auth_bytes.
package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrScramAuthenticationFailed is the single, deliberately generic error
// returned for any credential failure (wrong password, unknown user, bad
// proof) so that callers cannot distinguish the cases.
var ErrScramAuthenticationFailed = errors.New("scram: authentication failed")

// DefaultScramIterations is the RFC 7677 recommended minimum iteration count.
const DefaultScramIterations = 4096

// gs2HeaderBase64 is base64("n,,"), the channel-binding attribute value used
// when no channel binding is performed.
const gs2HeaderBase64 = "biws"

// ScramCredentials holds the server-side SCRAM-SHA-256 verifier material for
// one user. It marshals to/from the users-file JSON form:
//
//	{"salt": "<base64>", "stored_key": "<base64>", "server_key": "<base64>", "iterations": 4096}
type ScramCredentials struct {
	Salt       []byte
	StoredKey  []byte
	ServerKey  []byte
	Iterations int
}

type scramCredentialsJSON struct {
	Salt       string `json:"salt"`
	StoredKey  string `json:"stored_key"`
	ServerKey  string `json:"server_key"`
	Iterations int    `json:"iterations"`
}

// MarshalJSON encodes the credentials in the users-file format.
func (c ScramCredentials) MarshalJSON() ([]byte, error) {
	return json.Marshal(scramCredentialsJSON{
		Salt:       base64.StdEncoding.EncodeToString(c.Salt),
		StoredKey:  base64.StdEncoding.EncodeToString(c.StoredKey),
		ServerKey:  base64.StdEncoding.EncodeToString(c.ServerKey),
		Iterations: c.Iterations,
	})
}

// UnmarshalJSON decodes the users-file format, validating the base64 fields.
func (c *ScramCredentials) UnmarshalJSON(data []byte) error {
	var raw scramCredentialsJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	salt, err := base64.StdEncoding.DecodeString(raw.Salt)
	if err != nil {
		return fmt.Errorf("scram_sha256: invalid salt: %w", err)
	}
	storedKey, err := base64.StdEncoding.DecodeString(raw.StoredKey)
	if err != nil {
		return fmt.Errorf("scram_sha256: invalid stored_key: %w", err)
	}
	serverKey, err := base64.StdEncoding.DecodeString(raw.ServerKey)
	if err != nil {
		return fmt.Errorf("scram_sha256: invalid server_key: %w", err)
	}
	if raw.Iterations < 1 {
		return fmt.Errorf("scram_sha256: iterations must be >= 1, got %d", raw.Iterations)
	}
	c.Salt = salt
	c.StoredKey = storedKey
	c.ServerKey = serverKey
	c.Iterations = raw.Iterations
	return nil
}

// GenerateScramCredentials derives SCRAM-SHA-256 verifier material from a
// plaintext password with a fresh random 16-byte salt. Admins use this to
// build users-file entries; iterations <= 0 selects DefaultScramIterations.
func GenerateScramCredentials(password string, iterations int) (ScramCredentials, error) {
	if iterations <= 0 {
		iterations = DefaultScramIterations
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return ScramCredentials{}, fmt.Errorf("scram: failed to generate salt: %w", err)
	}
	salted := pbkdf2SHA256([]byte(password), salt, iterations, sha256.Size)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	serverKey := hmacSHA256(salted, []byte("Server Key"))
	return ScramCredentials{
		Salt:       salt,
		StoredKey:  storedKey[:],
		ServerKey:  serverKey,
		Iterations: iterations,
	}, nil
}

// pbkdf2SHA256 implements PBKDF2 with HMAC-SHA-256 (RFC 2898 / RFC 8018).
func pbkdf2SHA256(password, salt []byte, iterations, keyLen int) []byte {
	prf := hmac.New(sha256.New, password)
	hashLen := prf.Size()
	numBlocks := (keyLen + hashLen - 1) / hashLen
	dk := make([]byte, 0, numBlocks*hashLen)
	var blockIndex [4]byte
	u := make([]byte, hashLen)
	for block := 1; block <= numBlocks; block++ {
		// U1 = PRF(password, salt || INT_32_BE(block))
		prf.Reset()
		prf.Write(salt)
		binary.BigEndian.PutUint32(blockIndex[:], uint32(block))
		prf.Write(blockIndex[:])
		t := prf.Sum(nil)
		copy(u, t)
		// Un = PRF(password, Un-1); T = U1 xor U2 xor ... xor Uc
		for n := 2; n <= iterations; n++ {
			prf.Reset()
			prf.Write(u)
			u = prf.Sum(u[:0])
			for i := range t {
				t[i] ^= u[i]
			}
		}
		dk = append(dk, t...)
	}
	return dk[:keyLen]
}

func hmacSHA256(key, message []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(message)
	return mac.Sum(nil)
}

// fakeCredentialKey is a per-process random secret used to fabricate
// deterministic-per-username credentials for unknown users, so that the
// server-first-message (salt, iterations) is stable across attempts and user
// existence cannot be probed via errors, timing, or changing salts.
var fakeCredentialKey = func() []byte {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic(fmt.Sprintf("security: failed to seed scram fake-credential key: %v", err))
	}
	return key
}()

func fakeScramCredentials(username string) ScramCredentials {
	salt := hmacSHA256(fakeCredentialKey, []byte("fake-salt:"+username))[:16]
	storedKey := hmacSHA256(fakeCredentialKey, []byte("fake-stored-key:"+username))
	serverKey := hmacSHA256(fakeCredentialKey, []byte("fake-server-key:"+username))
	return ScramCredentials{
		Salt:       salt,
		StoredKey:  storedKey,
		ServerKey:  serverKey,
		Iterations: DefaultScramIterations,
	}
}

// generateNonce returns 24 base64 characters of fresh randomness (the base64
// alphabet never contains ',', so the result is a valid SCRAM nonce).
func generateNonce() (string, error) {
	raw := make([]byte, 18)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("scram: failed to generate nonce: %w", err)
	}
	return base64.RawStdEncoding.EncodeToString(raw), nil
}

// validNonce reports whether s is a non-empty sequence of printable ASCII
// characters excluding ',' (RFC 5802 printable production).
func validNonce(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x21 || c > 0x7e || c == ',' {
			return false
		}
	}
	return true
}

// encodeSaslName escapes '=' and ',' in a username per RFC 5802.
func encodeSaslName(name string) string {
	name = strings.ReplaceAll(name, "=", "=3D")
	return strings.ReplaceAll(name, ",", "=2C")
}

// decodeSaslName reverses encodeSaslName, rejecting invalid escapes.
func decodeSaslName(name string) (string, error) {
	if !strings.Contains(name, "=") {
		return name, nil
	}
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		if name[i] != '=' {
			b.WriteByte(name[i])
			continue
		}
		if i+2 >= len(name) {
			return "", errors.New("scram: invalid username escape")
		}
		switch name[i+1 : i+3] {
		case "2C":
			b.WriteByte(',')
		case "3D":
			b.WriteByte('=')
		default:
			return "", errors.New("scram: invalid username escape")
		}
		i += 2
	}
	return b.String(), nil
}

// scramServerState tracks the conversation phase.
type scramServerState int

const (
	scramServerExpectClientFirst scramServerState = iota
	scramServerExpectClientFinal
	scramServerDone
)

// ScramServer drives one server-side SCRAM-SHA-256 conversation. It is
// single-use: create one per SASL authentication attempt.
type ScramServer struct {
	lookup func(username string) (ScramCredentials, bool)
	state  scramServerState

	username        string
	userKnown       bool
	creds           ScramCredentials
	clientFirstBare string
	serverFirst     string
	combinedNonce   string
}

// NewScramConversation creates a server-side SCRAM-SHA-256 conversation.
// lookup resolves a username to its stored credentials; it must return
// ok=false for unknown users (the conversation substitutes indistinguishable
// fake credentials internally).
func NewScramConversation(lookup func(username string) (ScramCredentials, bool)) *ScramServer {
	return &ScramServer{lookup: lookup}
}

// HandleClientFirst parses the client-first-message and returns the
// server-first-message (round 1; the transport should send it back with
// challenge=true).
func (s *ScramServer) HandleClientFirst(clientFirst []byte) ([]byte, error) {
	if s.state != scramServerExpectClientFirst {
		return nil, errors.New("scram: unexpected client-first-message")
	}
	s.state = scramServerDone // only advanced past on success

	msg := string(clientFirst)
	// gs2 header: only "n,," (no channel binding, no authzid) is supported.
	switch {
	case strings.HasPrefix(msg, "p="):
		return nil, errors.New("scram: channel binding is not supported")
	case strings.HasPrefix(msg, "y"):
		return nil, errors.New("scram: channel binding flag 'y' is not supported")
	case !strings.HasPrefix(msg, "n,,"):
		return nil, errors.New("scram: malformed gs2 header, expected \"n,,\"")
	}
	bare := msg[len("n,,"):]
	if strings.HasPrefix(bare, "m=") {
		return nil, errors.New("scram: mandatory extensions are not supported")
	}
	attrs := strings.Split(bare, ",")
	if len(attrs) < 2 || !strings.HasPrefix(attrs[0], "n=") || !strings.HasPrefix(attrs[1], "r=") {
		return nil, errors.New("scram: malformed client-first-message")
	}
	username, err := decodeSaslName(attrs[0][2:])
	if err != nil {
		return nil, err
	}
	if username == "" {
		return nil, errors.New("scram: empty username")
	}
	clientNonce := attrs[1][2:]
	if !validNonce(clientNonce) {
		return nil, errors.New("scram: invalid client nonce")
	}

	creds, ok := s.lookup(username)
	if !ok {
		// Take the same code path with fabricated, per-username-stable
		// credentials; authentication will fail at proof verification.
		creds = fakeScramCredentials(username)
	}

	serverNonce, err := generateNonce()
	if err != nil {
		return nil, err
	}
	s.username = username
	s.userKnown = ok
	s.creds = creds
	s.clientFirstBare = bare
	s.combinedNonce = clientNonce + serverNonce
	s.serverFirst = fmt.Sprintf("r=%s,s=%s,i=%d",
		s.combinedNonce,
		base64.StdEncoding.EncodeToString(creds.Salt),
		creds.Iterations,
	)
	s.state = scramServerExpectClientFinal
	return []byte(s.serverFirst), nil
}

// HandleClientFinal verifies the client-final-message and, on success,
// returns the server-final-message and the authenticated username (round 2;
// the transport should send it back with success=true).
func (s *ScramServer) HandleClientFinal(clientFinal []byte) ([]byte, string, error) {
	if s.state != scramServerExpectClientFinal {
		return nil, "", errors.New("scram: unexpected client-final-message")
	}
	s.state = scramServerDone

	msg := string(clientFinal)
	// client-final-message = channel-binding "," nonce ["," extensions] "," proof
	proofIdx := strings.LastIndex(msg, ",p=")
	if proofIdx < 0 {
		return nil, "", errors.New("scram: malformed client-final-message, missing proof")
	}
	withoutProof := msg[:proofIdx]
	proofB64 := msg[proofIdx+len(",p="):]

	attrs := strings.Split(withoutProof, ",")
	if len(attrs) < 2 || !strings.HasPrefix(attrs[0], "c=") || !strings.HasPrefix(attrs[1], "r=") {
		return nil, "", errors.New("scram: malformed client-final-message")
	}
	if attrs[0][2:] != gs2HeaderBase64 {
		return nil, "", errors.New("scram: invalid channel binding in client-final-message")
	}
	nonce := attrs[1][2:]
	if subtle.ConstantTimeCompare([]byte(nonce), []byte(s.combinedNonce)) != 1 {
		return nil, "", errors.New("scram: nonce mismatch")
	}
	proof, err := base64.StdEncoding.DecodeString(proofB64)
	if err != nil || len(proof) != sha256.Size {
		return nil, "", errors.New("scram: malformed client proof")
	}

	authMessage := s.clientFirstBare + "," + s.serverFirst + "," + withoutProof
	clientSignature := hmacSHA256(s.creds.StoredKey, []byte(authMessage))
	clientKey := make([]byte, sha256.Size)
	for i := range clientKey {
		clientKey[i] = proof[i] ^ clientSignature[i]
	}
	candidateStoredKey := sha256.Sum256(clientKey)

	// Constant-time verification; unknown users always fail here, having
	// followed the identical computation path with fake credentials.
	proofOK := subtle.ConstantTimeCompare(candidateStoredKey[:], s.creds.StoredKey)
	known := 0
	if s.userKnown {
		known = 1
	}
	if proofOK&known != 1 {
		return nil, "", ErrScramAuthenticationFailed
	}

	serverSignature := hmacSHA256(s.creds.ServerKey, []byte(authMessage))
	serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSignature)
	return []byte(serverFinal), s.username, nil
}

// scramClientState tracks the client conversation phase.
type scramClientState int

const (
	scramClientInitial scramClientState = iota
	scramClientSentFirst
	scramClientSentFinal
	scramClientDone
)

// ScramClient drives one client-side SCRAM-SHA-256 conversation. It is
// single-use: create one per SASL authentication attempt.
type ScramClient struct {
	username string
	password string
	state    scramClientState

	clientNonce     string
	clientFirstBare string
	serverSignature []byte
}

// NewScramClient creates a client-side SCRAM-SHA-256 conversation for the
// given credentials.
func NewScramClient(username, password string) *ScramClient {
	return &ScramClient{username: username, password: password}
}

// ClientFirst returns the client-first-message to send as auth_bytes in
// round 1.
func (c *ScramClient) ClientFirst() ([]byte, error) {
	if c.state != scramClientInitial {
		return nil, errors.New("scram: ClientFirst called out of order")
	}
	nonce, err := generateNonce()
	if err != nil {
		return nil, err
	}
	c.clientNonce = nonce
	c.clientFirstBare = "n=" + encodeSaslName(c.username) + ",r=" + c.clientNonce
	c.state = scramClientSentFirst
	return []byte("n,," + c.clientFirstBare), nil
}

// HandleServerFirst processes the server-first-message (the round-1
// challenge) and returns the client-final-message for round 2.
func (c *ScramClient) HandleServerFirst(serverFirst []byte) ([]byte, error) {
	if c.state != scramClientSentFirst {
		return nil, errors.New("scram: HandleServerFirst called out of order")
	}
	c.state = scramClientDone // only advanced past on success

	msg := string(serverFirst)
	if strings.HasPrefix(msg, "m=") {
		return nil, errors.New("scram: mandatory extensions are not supported")
	}
	attrs := strings.Split(msg, ",")
	if len(attrs) < 3 || !strings.HasPrefix(attrs[0], "r=") ||
		!strings.HasPrefix(attrs[1], "s=") || !strings.HasPrefix(attrs[2], "i=") {
		return nil, errors.New("scram: malformed server-first-message")
	}
	combinedNonce := attrs[0][2:]
	if !strings.HasPrefix(combinedNonce, c.clientNonce) || len(combinedNonce) <= len(c.clientNonce) {
		return nil, errors.New("scram: server nonce does not extend client nonce")
	}
	if !validNonce(combinedNonce) {
		return nil, errors.New("scram: invalid server nonce")
	}
	salt, err := base64.StdEncoding.DecodeString(attrs[1][2:])
	if err != nil {
		return nil, errors.New("scram: malformed salt in server-first-message")
	}
	iterations, err := strconv.Atoi(attrs[2][2:])
	if err != nil || iterations < 1 {
		return nil, errors.New("scram: malformed iteration count in server-first-message")
	}

	withoutProof := "c=" + gs2HeaderBase64 + ",r=" + combinedNonce
	authMessage := c.clientFirstBare + "," + msg + "," + withoutProof

	salted := pbkdf2SHA256([]byte(c.password), salt, iterations, sha256.Size)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	clientSignature := hmacSHA256(storedKey[:], []byte(authMessage))
	proof := make([]byte, sha256.Size)
	for i := range proof {
		proof[i] = clientKey[i] ^ clientSignature[i]
	}
	serverKey := hmacSHA256(salted, []byte("Server Key"))
	c.serverSignature = hmacSHA256(serverKey, []byte(authMessage))

	c.state = scramClientSentFinal
	return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)), nil
}

// VerifyServerFinal checks the server-final-message, authenticating the
// server to the client. A nil return means mutual authentication succeeded.
func (c *ScramClient) VerifyServerFinal(serverFinal []byte) error {
	if c.state != scramClientSentFinal {
		return errors.New("scram: VerifyServerFinal called out of order")
	}
	c.state = scramClientDone

	msg := string(serverFinal)
	if strings.HasPrefix(msg, "e=") {
		return fmt.Errorf("scram: server returned error: %s", msg[2:])
	}
	if !strings.HasPrefix(msg, "v=") {
		return errors.New("scram: malformed server-final-message")
	}
	sig, err := base64.StdEncoding.DecodeString(strings.SplitN(msg[2:], ",", 2)[0])
	if err != nil {
		return errors.New("scram: malformed server signature")
	}
	if !hmac.Equal(sig, c.serverSignature) {
		return errors.New("scram: server signature verification failed")
	}
	return nil
}
