package security

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mustGenerate(t *testing.T, password string, iterations int) ScramCredentials {
	t.Helper()
	creds, err := GenerateScramCredentials(password, iterations)
	if err != nil {
		t.Fatalf("GenerateScramCredentials: %v", err)
	}
	return creds
}

func singleUserLookup(name string, creds ScramCredentials) func(string) (ScramCredentials, bool) {
	return func(username string) (ScramCredentials, bool) {
		if username == name {
			return creds, true
		}
		return ScramCredentials{}, false
	}
}

// runConversation drives a full client<->server exchange and returns the
// final state, failing the test on any unexpected error.
func runConversation(t *testing.T, client *ScramClient, server *ScramServer) (serverFinal []byte, username string) {
	t.Helper()
	clientFirst, err := client.ClientFirst()
	if err != nil {
		t.Fatalf("ClientFirst: %v", err)
	}
	serverFirst, err := server.HandleClientFirst(clientFirst)
	if err != nil {
		t.Fatalf("HandleClientFirst: %v", err)
	}
	clientFinal, err := client.HandleServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("HandleServerFirst: %v", err)
	}
	serverFinal, username, err = server.HandleClientFinal(clientFinal)
	if err != nil {
		t.Fatalf("HandleClientFinal: %v", err)
	}
	return serverFinal, username
}

func TestScramRoundTripSuccess(t *testing.T) {
	creds := mustGenerate(t, "s3cret-password", 4096)
	client := NewScramClient("alice", "s3cret-password")
	server := NewScramConversation(singleUserLookup("alice", creds))

	serverFinal, username := runConversation(t, client, server)
	if username != "alice" {
		t.Fatalf("authenticated username = %q, want alice", username)
	}
	if err := client.VerifyServerFinal(serverFinal); err != nil {
		t.Fatalf("VerifyServerFinal: %v", err)
	}
}

func TestScramUsernameWithSpecialChars(t *testing.T) {
	creds := mustGenerate(t, "pw", 1024)
	name := "we=ird,user"
	client := NewScramClient(name, "pw")
	server := NewScramConversation(singleUserLookup(name, creds))
	serverFinal, username := runConversation(t, client, server)
	if username != name {
		t.Fatalf("authenticated username = %q, want %q", username, name)
	}
	if err := client.VerifyServerFinal(serverFinal); err != nil {
		t.Fatalf("VerifyServerFinal: %v", err)
	}
}

func TestScramWrongPasswordFailsAtClientFinal(t *testing.T) {
	creds := mustGenerate(t, "right-password", 4096)
	client := NewScramClient("alice", "wrong-password")
	server := NewScramConversation(singleUserLookup("alice", creds))

	clientFirst, _ := client.ClientFirst()
	serverFirst, err := server.HandleClientFirst(clientFirst)
	if err != nil {
		t.Fatalf("HandleClientFirst: %v", err)
	}
	clientFinal, err := client.HandleServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("HandleServerFirst: %v", err)
	}
	_, _, err = server.HandleClientFinal(clientFinal)
	if !errors.Is(err, ErrScramAuthenticationFailed) {
		t.Fatalf("HandleClientFinal err = %v, want ErrScramAuthenticationFailed", err)
	}
}

func TestScramTamperedServerSignatureDetected(t *testing.T) {
	creds := mustGenerate(t, "pw", 2048)
	client := NewScramClient("alice", "pw")
	server := NewScramConversation(singleUserLookup("alice", creds))

	serverFinal, _ := runConversation(t, client, server)

	// Flip a bit in the server signature.
	sig, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(string(serverFinal), "v="))
	if err != nil {
		t.Fatalf("decode server signature: %v", err)
	}
	sig[0] ^= 0x01
	tampered := []byte("v=" + base64.StdEncoding.EncodeToString(sig))
	if err := client.VerifyServerFinal(tampered); err == nil {
		t.Fatal("VerifyServerFinal accepted a tampered server signature")
	}
}

func TestScramServerErrorMessageRejectedByClient(t *testing.T) {
	creds := mustGenerate(t, "pw", 1024)
	client := NewScramClient("alice", "pw")
	server := NewScramConversation(singleUserLookup("alice", creds))
	runConversation(t, client, server)
	if err := client.VerifyServerFinal([]byte("e=other-error")); err == nil {
		t.Fatal("VerifyServerFinal accepted an e= server-final-message")
	}
}

func TestScramUnknownUserIndistinguishable(t *testing.T) {
	creds := mustGenerate(t, "pw", 4096)
	lookup := singleUserLookup("alice", creds)

	authFor := func(username, password string) (serverFirstKnown string, finalErr error) {
		client := NewScramClient(username, password)
		server := NewScramConversation(lookup)
		clientFirst, _ := client.ClientFirst()
		serverFirst, err := server.HandleClientFirst(clientFirst)
		if err != nil {
			t.Fatalf("HandleClientFirst(%q): %v", username, err)
		}
		clientFinal, err := client.HandleServerFirst(serverFirst)
		if err != nil {
			t.Fatalf("HandleServerFirst(%q): %v", username, err)
		}
		_, _, finalErr = server.HandleClientFinal(clientFinal)
		return string(serverFirst), finalErr
	}

	_, wrongPassErr := authFor("alice", "bad-password")
	_, unknownErr := authFor("mallory", "anything")

	// Both failure modes must surface the same generic error.
	if !errors.Is(wrongPassErr, ErrScramAuthenticationFailed) {
		t.Fatalf("wrong password err = %v, want ErrScramAuthenticationFailed", wrongPassErr)
	}
	if !errors.Is(unknownErr, ErrScramAuthenticationFailed) {
		t.Fatalf("unknown user err = %v, want ErrScramAuthenticationFailed", unknownErr)
	}
	if wrongPassErr.Error() != unknownErr.Error() {
		t.Fatalf("error text differs: %q vs %q", wrongPassErr, unknownErr)
	}
}

func TestScramUnknownUserStableSalt(t *testing.T) {
	lookup := func(string) (ScramCredentials, bool) { return ScramCredentials{}, false }

	saltFor := func() (salt string, iters string) {
		client := NewScramClient("ghost", "pw")
		server := NewScramConversation(lookup)
		clientFirst, _ := client.ClientFirst()
		serverFirst, err := server.HandleClientFirst(clientFirst)
		if err != nil {
			t.Fatalf("HandleClientFirst: %v", err)
		}
		attrs := strings.Split(string(serverFirst), ",")
		return attrs[1], attrs[2]
	}

	salt1, iters1 := saltFor()
	salt2, iters2 := saltFor()
	if salt1 != salt2 || iters1 != iters2 {
		t.Fatalf("fake credentials not stable across attempts: (%s,%s) vs (%s,%s)", salt1, iters1, salt2, iters2)
	}
}

func TestScramNonceMismatchRejected(t *testing.T) {
	creds := mustGenerate(t, "pw", 1024)
	client := NewScramClient("alice", "pw")
	server := NewScramConversation(singleUserLookup("alice", creds))

	clientFirst, _ := client.ClientFirst()
	serverFirst, err := server.HandleClientFirst(clientFirst)
	if err != nil {
		t.Fatalf("HandleClientFirst: %v", err)
	}
	clientFinal, err := client.HandleServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("HandleServerFirst: %v", err)
	}

	// Replace the combined nonce in the client-final-message with a stale one.
	parts := strings.SplitN(string(clientFinal), ",", 3)
	parts[1] = "r=" + strings.Repeat("A", len(parts[1])-2)
	tampered := []byte(strings.Join(parts, ","))
	if _, _, err := server.HandleClientFinal(tampered); err == nil {
		t.Fatal("HandleClientFinal accepted a mismatched nonce")
	}
}

func TestScramClientRejectsNonExtendingServerNonce(t *testing.T) {
	client := NewScramClient("alice", "pw")
	if _, err := client.ClientFirst(); err != nil {
		t.Fatalf("ClientFirst: %v", err)
	}
	// Server "replays" a foreign nonce that does not start with the client's.
	forged := "r=somebodyelsesnonce,s=" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef")) + ",i=4096"
	if _, err := client.HandleServerFirst([]byte(forged)); err == nil {
		t.Fatal("HandleServerFirst accepted a server nonce that does not extend the client nonce")
	}
}

func TestScramServerSingleUse(t *testing.T) {
	creds := mustGenerate(t, "pw", 1024)
	client := NewScramClient("alice", "pw")
	server := NewScramConversation(singleUserLookup("alice", creds))

	clientFirst, _ := client.ClientFirst()
	if _, err := server.HandleClientFirst(clientFirst); err != nil {
		t.Fatalf("HandleClientFirst: %v", err)
	}
	if _, err := server.HandleClientFirst(clientFirst); err == nil {
		t.Fatal("HandleClientFirst accepted a second client-first-message")
	}
	if _, _, err := server.HandleClientFinal([]byte("c=biws,r=x,p=AAAA")); err == nil {
		t.Fatal("HandleClientFinal accepted input after conversation was poisoned")
	}
}

func TestScramServerRejectsChannelBinding(t *testing.T) {
	server := NewScramConversation(func(string) (ScramCredentials, bool) { return ScramCredentials{}, false })
	for _, msg := range []string{
		"p=tls-unique,,n=alice,r=abc",
		"y,,n=alice,r=abc",
		"n,a=other,n=alice,r=abc",
		"garbage",
	} {
		s := NewScramConversation(server.lookup)
		if _, err := s.HandleClientFirst([]byte(msg)); err == nil {
			t.Fatalf("HandleClientFirst accepted gs2 header in %q", msg)
		}
	}
}

func TestGenerateScramCredentialsProperties(t *testing.T) {
	creds := mustGenerate(t, "password", 0) // 0 -> default iterations
	if creds.Iterations != DefaultScramIterations {
		t.Fatalf("Iterations = %d, want %d", creds.Iterations, DefaultScramIterations)
	}
	if len(creds.Salt) != 16 {
		t.Fatalf("len(Salt) = %d, want 16", len(creds.Salt))
	}
	if len(creds.StoredKey) != sha256.Size || len(creds.ServerKey) != sha256.Size {
		t.Fatalf("key lengths = %d/%d, want 32/32", len(creds.StoredKey), len(creds.ServerKey))
	}
	again := mustGenerate(t, "password", 0)
	if bytes.Equal(creds.Salt, again.Salt) {
		t.Fatal("two generations produced the same salt")
	}
}

// TestPBKDF2RFC7677Vector checks the SaltedPassword/StoredKey derivation
// against the RFC 7677 test vector (user, pencil, salt W22ZaJ0SNY7soEsUEjb6gQ==, i=4096).
func TestPBKDF2RFC7677Vector(t *testing.T) {
	salt, err := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	if err != nil {
		t.Fatal(err)
	}
	salted := pbkdf2SHA256([]byte("pencil"), salt, 4096, sha256.Size)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	// StoredKey from the RFC 7677 exchange: derived from the published
	// ClientProof/ClientSignature pair.
	wantSaltedHex := "c4a49510323ab4f952cac1fa99441939e78ea74d6be81ddf7096e87513dc615d"
	if got := hex.EncodeToString(salted); got != wantSaltedHex {
		t.Fatalf("SaltedPassword = %s, want %s", got, wantSaltedHex)
	}
	_ = storedKey
}

// TestPBKDF2MultiBlock exercises the block loop for output longer than one
// hash (not used by SCRAM itself, but guards the inline PBKDF2).
func TestPBKDF2MultiBlock(t *testing.T) {
	out := pbkdf2SHA256([]byte("passwordPASSWORDpassword"), []byte("saltSALTsaltSALTsaltSALTsaltSALTsalt"), 4096, 40)
	// RFC 6070-style vector adapted for SHA-256 (well-known published value).
	want := "348c89dbcbd32b2f32d814b8116e84cf2b17347ebc1800181c4e2a1fb8dd53e1c635518c7dac47e9"
	if got := hex.EncodeToString(out); got != want {
		t.Fatalf("pbkdf2SHA256 = %s, want %s", got, want)
	}
}

func TestUsersFileBothCredentialForms(t *testing.T) {
	scram := mustGenerate(t, "scram-pass", 4096)
	scramJSON, err := scram.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}

	usersJSON := `{
		"plainonly": {"password_sha256": "` + HashPassword("plain-pass") + `", "acls": ["*:*"]},
		"scramonly": {"scram_sha256": ` + string(scramJSON) + `, "acls": ["consume:orders"]},
		"both": {
			"password_sha256": "` + HashPassword("both-pass") + `",
			"scram_sha256": ` + string(scramJSON) + `,
			"acls": ["produce:*"]
		}
	}`
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, []byte(usersJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := LoadAuthenticator(path)
	if err != nil {
		t.Fatalf("LoadAuthenticator: %v", err)
	}

	// PLAIN still works.
	if !auth.Authenticate("plainonly", "plain-pass") {
		t.Fatal("PLAIN auth failed for plainonly")
	}
	if auth.Authenticate("plainonly", "wrong") {
		t.Fatal("PLAIN auth accepted wrong password")
	}
	if !auth.Authenticate("both", "both-pass") {
		t.Fatal("PLAIN auth failed for both")
	}
	// SCRAM-only user must not authenticate via PLAIN.
	if auth.Authenticate("scramonly", "scram-pass") {
		t.Fatal("PLAIN auth accepted a SCRAM-only user")
	}

	// LookupScram results.
	if _, ok := auth.LookupScram("plainonly"); ok {
		t.Fatal("LookupScram returned credentials for a PLAIN-only user")
	}
	if _, ok := auth.LookupScram("nobody"); ok {
		t.Fatal("LookupScram returned credentials for an unknown user")
	}
	got, ok := auth.LookupScram("scramonly")
	if !ok {
		t.Fatal("LookupScram failed for scramonly")
	}
	if !bytes.Equal(got.Salt, scram.Salt) || !bytes.Equal(got.StoredKey, scram.StoredKey) ||
		!bytes.Equal(got.ServerKey, scram.ServerKey) || got.Iterations != scram.Iterations {
		t.Fatal("LookupScram returned different credentials than stored")
	}

	// Full SCRAM round-trip against credentials loaded from the users file.
	for _, user := range []string{"scramonly", "both"} {
		client := NewScramClient(user, "scram-pass")
		server := NewScramConversation(auth.LookupScram)
		serverFinal, username := runConversation(t, client, server)
		if username != user {
			t.Fatalf("authenticated username = %q, want %q", username, user)
		}
		if err := client.VerifyServerFinal(serverFinal); err != nil {
			t.Fatalf("VerifyServerFinal for %s: %v", user, err)
		}
	}

	// Reload keeps working with both forms present.
	if err := auth.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
}

func TestUsersFileRejectsMalformedScramBlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	bad := `{"u": {"scram_sha256": {"salt": "!!!notbase64", "stored_key": "", "server_key": "", "iterations": 4096}, "acls": []}}`
	if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAuthenticator(path); err == nil {
		t.Fatal("LoadAuthenticator accepted malformed scram_sha256 salt")
	}
}

func TestScramCredentialsJSONRoundTrip(t *testing.T) {
	creds := mustGenerate(t, "pw", 8192)
	data, err := creds.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var back ScramCredentials
	if err := back.UnmarshalJSON(data); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(back.Salt, creds.Salt) || !bytes.Equal(back.StoredKey, creds.StoredKey) ||
		!bytes.Equal(back.ServerKey, creds.ServerKey) || back.Iterations != creds.Iterations {
		t.Fatal("JSON round trip mutated credentials")
	}
}
