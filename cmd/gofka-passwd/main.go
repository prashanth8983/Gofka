// Command gofka-passwd generates entries for the Gofka broker users file
// (--sasl.users). It reads the password from stdin and prints a ready-to-paste
// JSON fragment for one user:
//
//	{"<username>": {"password_sha256": "...", "scram_sha256": {...}, "acls": [...]}}
//
// Usage:
//
//	gofka-passwd [-mechanism plain|scram-sha256|both] [-iterations N] [-acls "produce:orders,consume:*"] <username>
//
// The password is read as a single line from stdin, so piping is supported:
//
//	echo -n 'secret' | gofka-passwd -mechanism both -acls 'produce:*' alice
//
// When stdin is a terminal a "Password:" prompt is printed to stderr. Note
// that the terminal echoes what you type (the tool is dependency-free and
// does not disable echo); prefer piping in scripts.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/prashanth8983/gofka/pkg/security"
)

// userEntry mirrors the broker users-file record shape (see
// pkg/security.LoadAuthenticator). Only the requested credential forms are
// emitted thanks to omitempty.
type userEntry struct {
	PasswordSHA256 string                     `json:"password_sha256,omitempty"`
	ScramSHA256    *security.ScramCredentials `json:"scram_sha256,omitempty"`
	Acls           []string                   `json:"acls"`
}

// buildEntry derives the credential material for one user. mechanism is one
// of "plain", "scram-sha256" or "both"; iterations <= 0 selects
// security.DefaultScramIterations.
func buildEntry(password, mechanism string, iterations int, acls []string) (userEntry, error) {
	if acls == nil {
		acls = []string{}
	}
	e := userEntry{Acls: acls}
	wantPlain := mechanism == "plain" || mechanism == "both"
	wantScram := mechanism == "scram-sha256" || mechanism == "both"
	if !wantPlain && !wantScram {
		return userEntry{}, fmt.Errorf("unknown mechanism %q (want plain, scram-sha256 or both)", mechanism)
	}
	if wantPlain {
		e.PasswordSHA256 = security.HashPassword(password)
	}
	if wantScram {
		creds, err := security.GenerateScramCredentials(password, iterations)
		if err != nil {
			return userEntry{}, err
		}
		e.ScramSHA256 = &creds
	}
	return e, nil
}

// parseACLs splits a comma-separated ACL list, dropping empty items.
func parseACLs(s string) []string {
	acls := []string{}
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			acls = append(acls, a)
		}
	}
	return acls
}

// readPassword reads one line from stdin (the password), prompting on stderr
// when stdin is a terminal.
func readPassword() (string, error) {
	if info, err := os.Stdin.Stat(); err == nil && info.Mode()&os.ModeCharDevice != 0 {
		fmt.Fprint(os.Stderr, "Password: ")
	}
	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil && line == "" {
		return "", fmt.Errorf("failed to read password from stdin: %w", err)
	}
	password := strings.TrimRight(line, "\r\n")
	if password == "" {
		return "", fmt.Errorf("empty password")
	}
	return password, nil
}

func main() {
	mechanism := flag.String("mechanism", "both", "Credential forms to generate: plain, scram-sha256, or both")
	iterations := flag.Int("iterations", security.DefaultScramIterations, "SCRAM-SHA-256 PBKDF2 iteration count")
	acls := flag.String("acls", "", `Comma-separated ACLs, e.g. "produce:orders,consume:*" ("*:*" grants everything)`)
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(),
			"Usage: gofka-passwd [-mechanism plain|scram-sha256|both] [-iterations N] [-acls \"produce:orders,consume:*\"] <username>\n\n"+
				"Reads the password from stdin (pipe it: echo -n 'pw' | gofka-passwd alice)\n"+
				"and prints a users-file JSON fragment for the broker's --sasl.users file.\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	username := flag.Arg(0)

	password, err := readPassword()
	if err != nil {
		fmt.Fprintf(os.Stderr, "gofka-passwd: %v\n", err)
		os.Exit(1)
	}

	entry, err := buildEntry(password, *mechanism, *iterations, parseACLs(*acls))
	if err != nil {
		fmt.Fprintf(os.Stderr, "gofka-passwd: %v\n", err)
		os.Exit(1)
	}

	out, err := json.MarshalIndent(map[string]userEntry{username: entry}, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "gofka-passwd: failed to encode entry: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(out))
}
