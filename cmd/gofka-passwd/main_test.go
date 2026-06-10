package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/prashanth8983/gofka/pkg/security"
)

// TestBuildEntryShapes verifies that only the requested credential forms are
// present in the generated entry (shape check; SCRAM salt is random so exact
// bytes cannot be golden-tested).
func TestBuildEntryShapes(t *testing.T) {
	cases := []struct {
		mechanism string
		wantPlain bool
		wantScram bool
	}{
		{"plain", true, false},
		{"scram-sha256", false, true},
		{"both", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.mechanism, func(t *testing.T) {
			e, err := buildEntry("secret", tc.mechanism, 0, []string{"produce:orders"})
			if err != nil {
				t.Fatalf("buildEntry(%q): %v", tc.mechanism, err)
			}
			if got := e.PasswordSHA256 != ""; got != tc.wantPlain {
				t.Errorf("password_sha256 present = %v, want %v", got, tc.wantPlain)
			}
			if got := e.ScramSHA256 != nil; got != tc.wantScram {
				t.Errorf("scram_sha256 present = %v, want %v", got, tc.wantScram)
			}
			if tc.wantPlain && e.PasswordSHA256 != security.HashPassword("secret") {
				t.Errorf("password_sha256 is not the SHA-256 of the password")
			}
			if tc.wantScram && e.ScramSHA256.Iterations != security.DefaultScramIterations {
				t.Errorf("iterations = %d, want default %d", e.ScramSHA256.Iterations, security.DefaultScramIterations)
			}
			if !reflect.DeepEqual(e.Acls, []string{"produce:orders"}) {
				t.Errorf("acls = %v", e.Acls)
			}
		})
	}

	if _, err := buildEntry("secret", "bogus", 0, nil); err == nil {
		t.Errorf("buildEntry with unknown mechanism should fail")
	}
}

// TestGeneratedEntryRoundTrips writes a generated entry to a temp users file,
// loads it with the broker-side Authenticator, and verifies both PLAIN
// authentication and a full SCRAM-SHA-256 conversation succeed.
func TestGeneratedEntryRoundTrips(t *testing.T) {
	const user, pass = "alice", "s3cret"

	entry, err := buildEntry(pass, "both", 0, parseACLs("produce:orders, consume:*"))
	if err != nil {
		t.Fatalf("buildEntry: %v", err)
	}

	data, err := json.MarshalIndent(map[string]userEntry{user: entry}, "", "  ")
	if err != nil {
		t.Fatalf("marshal users file: %v", err)
	}
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write users file: %v", err)
	}

	auth, err := security.LoadAuthenticator(path)
	if err != nil {
		t.Fatalf("LoadAuthenticator: %v", err)
	}

	// PLAIN
	if !auth.Authenticate(user, pass) {
		t.Errorf("PLAIN authentication with the correct password failed")
	}
	if auth.Authenticate(user, "wrong") {
		t.Errorf("PLAIN authentication with a wrong password succeeded")
	}

	// ACLs survived the trip.
	if !auth.Authorize(user, security.OpProduce, "orders") {
		t.Errorf("expected produce:orders to be authorized")
	}
	if auth.Authorize(user, security.OpProduce, "other") {
		t.Errorf("produce:other should be denied")
	}

	// Full SCRAM-SHA-256 conversation against the loaded credentials.
	client := security.NewScramClient(user, pass)
	server := security.NewScramConversation(auth.LookupScram)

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
	serverFinal, authedUser, err := server.HandleClientFinal(clientFinal)
	if err != nil {
		t.Fatalf("HandleClientFinal (SCRAM proof rejected): %v", err)
	}
	if authedUser != user {
		t.Errorf("authenticated username = %q, want %q", authedUser, user)
	}
	if err := client.VerifyServerFinal(serverFinal); err != nil {
		t.Errorf("VerifyServerFinal: %v", err)
	}

	// And a wrong password must fail the conversation.
	badClient := security.NewScramClient(user, "wrong")
	badServer := security.NewScramConversation(auth.LookupScram)
	cf, err := badClient.ClientFirst()
	if err != nil {
		t.Fatalf("ClientFirst (bad): %v", err)
	}
	sf, err := badServer.HandleClientFirst(cf)
	if err != nil {
		t.Fatalf("HandleClientFirst (bad): %v", err)
	}
	cfin, err := badClient.HandleServerFirst(sf)
	if err != nil {
		t.Fatalf("HandleServerFirst (bad): %v", err)
	}
	if _, _, err := badServer.HandleClientFinal(cfin); err == nil {
		t.Errorf("SCRAM conversation with a wrong password succeeded")
	}
}

func TestParseACLs(t *testing.T) {
	if got := parseACLs(""); len(got) != 0 {
		t.Errorf("parseACLs(\"\") = %v, want empty", got)
	}
	want := []string{"produce:orders", "consume:*"}
	if got := parseACLs(" produce:orders ,, consume:* "); !reflect.DeepEqual(got, want) {
		t.Errorf("parseACLs = %v, want %v", got, want)
	}
}
