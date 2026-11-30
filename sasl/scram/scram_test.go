package scram_test

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/scram"
	xdgscram "github.com/xdg-go/scram"
)

const (
	testUsername = "alice"
	testPassword = "correct-horse-battery-staple"
	testSalt     = "0123456789abcdef"
	testIters    = 4096
)

// newCredentials returns the stored credentials for a user, as a broker would
// keep them.
func newCredentials(t *testing.T, algo scram.Algorithm, username, password string) xdgscram.StoredCredentials {
	t.Helper()
	client, err := xdgscram.HashGeneratorFcn(algo.Hash).NewClient(username, password, "")
	if err != nil {
		t.Fatalf("failed to create scram client: %v", err)
	}
	return client.GetStoredCredentials(xdgscram.KeyFactors{Salt: testSalt, Iters: testIters})
}

type serverMode int

const (
	serverNormal serverMode = iota
	serverRejectsProof
	serverCorruptProof
	serverEchoesNonce
	serverForeignNonce
)

// emptyServerFirst returns a server-first message carrying nonce.
func serverFirst(nonce string) string {
	salt := base64.StdEncoding.EncodeToString([]byte(testSalt))
	return "r=" + nonce + ",s=" + salt + ",i=" + itoa(testIters)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}

// clientNonce extracts the client nonce from a client-first message.
func clientNonce(t *testing.T, clientFirst string) string {
	t.Helper()
	i := strings.LastIndex(clientFirst, ",r=")
	if i < 0 {
		t.Fatalf("client-first message has no nonce: %q", clientFirst)
	}
	return clientFirst[i+len(",r="):]
}

// runExchange drives a full client/server SCRAM exchange using the given
// mechanism and returns the final error reported by the client.
func runExchange(t *testing.T, mech sasl.Mechanism, mode serverMode) (err error, clientData []string) {
	t.Helper()

	creds := newCredentials(t, scram.SHA256, testUsername, testPassword)
	if mode == serverRejectsProof {
		// The broker knows a different password, so the client's proof is
		// rejected.
		creds = newCredentials(t, scram.SHA256, testUsername, "not-the-password")
	}

	server, err := xdgscram.HashGeneratorFcn(scram.SHA256.Hash).NewServer(func(name string) (xdgscram.StoredCredentials, error) {
		if name != testUsername {
			return xdgscram.StoredCredentials{}, errors.New("unknown user")
		}
		return creds, nil
	})
	if err != nil {
		t.Fatalf("failed to create scram server: %v", err)
	}
	convo := server.NewConversation()

	sess, data, err := mech.Start(context.Background())
	if err != nil {
		return err, nil
	}
	clientData = append(clientData, string(data))

	for step := 0; step < 4; step++ {
		var challenge string
		var serverErr error
		if step == 0 {
			switch mode {
			case serverEchoesNonce:
				challenge = serverFirst(clientNonce(t, string(data)))
			case serverForeignNonce:
				challenge = serverFirst("bm90LXRoZS1jbGllbnQtbm9uY2U=")
			default:
				challenge, serverErr = convo.Step(string(data))
			}
		} else {
			challenge, serverErr = convo.Step(string(data))
			if mode == serverCorruptProof && strings.HasPrefix(challenge, "v=") {
				// Replace the server proof with one that cannot verify.
				challenge = "v=" + base64.StdEncoding.EncodeToString([]byte("not a real proof"))
			}
		}
		// A real broker signals a rejected exchange with an error message
		// (e.g. "e=invalid-proof") on the wire and may or may not close the
		// connection; deliver the message to the client before surfacing the
		// server-side error.
		if serverErr != nil && challenge == "" {
			return serverErr, clientData
		}

		done, response, err := sess.Next(context.Background(), []byte(challenge))
		if err != nil {
			return err, clientData
		}
		if len(response) > 0 {
			data = response
			clientData = append(clientData, string(response))
		}
		if done {
			return nil, clientData
		}
	}

	return errors.New("exchange did not complete"), clientData
}

func TestSCRAMAuthenticationSucceeds(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	if err, _ := runExchange(t, mech, serverNormal); err != nil {
		t.Fatalf("expected a successful authentication, got %v", err)
	}
}

// TestSCRAMNonceIsFreshPerAttempt verifies that every authentication attempt
// uses a newly generated client nonce, so a reconnect can never replay the
// previous exchange.
func TestSCRAMNonceIsFreshPerAttempt(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	seen := make(map[string]bool)
	for attempt := 0; attempt < 8; attempt++ {
		sess, data, err := mech.Start(context.Background())
		if err != nil {
			t.Fatalf("attempt %d: failed to start: %v", attempt, err)
		}
		nonce := clientNonce(t, string(data))
		if nonce == "" {
			t.Fatalf("attempt %d: empty nonce", attempt)
		}
		if seen[nonce] {
			t.Fatalf("attempt %d: nonce %q was reused across attempts", attempt, nonce)
		}
		seen[nonce] = true
		if sess == nil {
			t.Fatalf("attempt %d: nil state machine", attempt)
		}
	}

	// The mechanism must remain usable after a failed exchange as well.
	invalid, err := scram.Mechanism(scram.SHA256, testUsername, "not-the-password")
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}
	if err, _ := runExchange(t, invalid, serverNormal); err == nil {
		t.Fatal("expected the authentication to fail")
	}
	if err, _ := runExchange(t, invalid, serverNormal); err == nil {
		t.Fatal("expected the second authentication to fail")
	}
	// and a mechanism which failed must not affect a fresh attempt of a
	// valid mechanism.
	if err, _ := runExchange(t, mech, serverNormal); err != nil {
		t.Fatalf("expected a successful authentication after failures, got %v", err)
	}
}

// TestSCRAMServerProofInvalid verifies that a server which cannot prove that
// it knows the stored credentials is rejected, and that the rejection is
// reported as a server-proof failure rather than as a network error.
func TestSCRAMServerProofInvalid(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	err, _ = runExchange(t, mech, serverCorruptProof)
	if err == nil {
		t.Fatal("expected a corrupt server proof to be rejected")
	}
	if !errors.Is(err, sasl.ErrServerProofInvalid) {
		t.Fatalf("expected sasl.ErrServerProofInvalid, got %v", err)
	}
	if errors.Is(err, sasl.ErrAuthenticationFailed) {
		t.Fatalf("a server-proof failure must not be reported as a client credential rejection: %v", err)
	}
}

// TestSCRAMClientProofRejected verifies that a broker rejecting the client's
// proof is reported as an authentication failure.
func TestSCRAMClientProofRejected(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	err, _ = runExchange(t, mech, serverRejectsProof)
	if err == nil {
		t.Fatal("expected the client proof to be rejected")
	}
	if !errors.Is(err, sasl.ErrAuthenticationFailed) {
		t.Fatalf("expected sasl.ErrAuthenticationFailed, got %v", err)
	}
	if errors.Is(err, sasl.ErrServerProofInvalid) {
		t.Fatalf("a client proof rejection must not be reported as a server proof failure: %v", err)
	}
}

// TestSCRAMNonceDowngradeRejected verifies that a server which echoes the
// client nonce, or substitutes its own, is rejected instead of being accepted
// as authenticating the exchange.
func TestSCRAMNonceDowngradeRejected(t *testing.T) {
	for _, mode := range []serverMode{serverEchoesNonce, serverForeignNonce} {
		t.Run(modeName(mode), func(t *testing.T) {
			mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
			if err != nil {
				t.Fatalf("failed to create mechanism: %v", err)
			}
			err, _ = runExchange(t, mech, mode)
			if err == nil {
				t.Fatal("expected the exchange to be rejected")
			}
			if !errors.Is(err, sasl.ErrInvalidChallenge) {
				t.Fatalf("expected sasl.ErrInvalidChallenge, got %v", err)
			}
		})
	}
}

func modeName(mode serverMode) string {
	switch mode {
	case serverEchoesNonce:
		return "echoed nonce"
	case serverForeignNonce:
		return "foreign nonce"
	default:
		return "other"
	}
}

// TestSCRAMErrorsDoNotLeakSecrets verifies that no error reported by the
// mechanism contains the credentials or the nonce.
func TestSCRAMErrorsDoNotLeakSecrets(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, testUsername, testPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	for _, mode := range []serverMode{serverRejectsProof, serverCorruptProof, serverEchoesNonce, serverForeignNonce} {
		err, clientData := runExchange(t, mech, mode)
		if err == nil {
			t.Fatalf("%s: expected an error", modeName(mode))
		}
		msg := err.Error()
		for _, secret := range []string{testUsername, testPassword} {
			if strings.Contains(msg, secret) {
				t.Fatalf("%s: error leaks sensitive value %q: %v", modeName(mode), secret, err)
			}
		}
		for _, data := range clientData {
			nonce := clientNonce(t, data)
			if nonce != "" && strings.Contains(msg, nonce) {
				t.Fatalf("%s: error leaks the client nonce: %v", modeName(mode), err)
			}
		}
	}
}

// TestSCRAMCredentialErrorsDoNotLeakPassword verifies that a SASLprep failure
// while constructing the mechanism does not reveal the password.
func TestSCRAMCredentialErrorsDoNotLeakPassword(t *testing.T) {
	const badPassword = "bad\x07password"
	_, err := scram.Mechanism(scram.SHA256, testUsername, badPassword)
	if err == nil {
		t.Skip("this version of the scram library accepted the password")
	}
	if strings.Contains(err.Error(), badPassword) || strings.Contains(err.Error(), testUsername) {
		t.Fatalf("error leaks credentials: %v", err)
	}
}
