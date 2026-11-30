package scram

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"strings"

	"github.com/segmentio/kafka-go/sasl"
	xdgscram "github.com/xdg-go/scram"
)

// Algorithm determines the hash function used by SCRAM to protect the user's
// credentials.
type Algorithm interface {
	// Name returns the algorithm's name, e.g. "SCRAM-SHA-256"
	Name() string

	// Hash returns a new hash.Hash.
	Hash() hash.Hash
}

type sha256Algo struct{}

func (sha256Algo) Name() string {
	return "SCRAM-SHA-256"
}

func (sha256Algo) Hash() hash.Hash {
	return sha256.New()
}

type sha512Algo struct{}

func (sha512Algo) Name() string {
	return "SCRAM-SHA-512"
}

func (sha512Algo) Hash() hash.Hash {
	return sha512.New()
}

var (
	SHA256 Algorithm = sha256Algo{}
	SHA512 Algorithm = sha512Algo{}
)

// nonceSize is the number of random bytes mixed into the client nonce of
// every authentication attempt.
const nonceSize = 24

// newNonce returns a fresh client nonce.  RFC 5802 requires the client nonce
// to be unique to a single conversation, so a new nonce must be generated for
// every connection and every reconnection; reusing one would make the
// exchange replayable.  The nonce is base64 encoded, which guarantees that it
// only contains printable ASCII characters and never the ',' separator used
// by SCRAM messages.
func newNonce() string {
	var raw [nonceSize]byte
	_, _ = rand.Read(raw[:]) // never fails, always fills the buffer
	return base64.StdEncoding.EncodeToString(raw[:])
}

type mechanism struct {
	algo   Algorithm
	client *xdgscram.Client
}

// session holds the state of exactly one SCRAM exchange.  A session is
// created by mechanism.Start and is only ever used for the connection that
// requested it; it is never shared or carried over to a new connection.
type session struct {
	convo *xdgscram.ClientConversation
	nonce string
	phase int
}

const (
	// phaseServerFirst is the state in which the session expects the
	// server-first message (nonce, salt, iterations).
	phaseServerFirst = iota
	// phaseServerFinal is the state in which the session expects the
	// server-final message (the server proof or an error).
	phaseServerFinal
	// phaseDone is the state after a completed exchange.
	phaseDone
)

// Mechanism returns a new sasl.Mechanism that will use SCRAM with the provided
// Algorithm to securely transmit the provided credentials to Kafka.
//
// SCRAM-SHA-256 and SCRAM-SHA-512 were added to Kafka in 0.10.2.0.  These
// mechanisms will not work with older versions.
func Mechanism(algo Algorithm, username, password string) (sasl.Mechanism, error) {
	hashGen := xdgscram.HashGeneratorFcn(algo.Hash)
	client, err := hashGen.NewClient(username, password, "")
	if err != nil {
		// The underlying library may include the credentials (and in some
		// versions the plaintext password) in the error it returns when the
		// SASLprep normalization fails.  Never propagate that detail: it
		// would leak sensitive material into logs and error strings.
		return nil, fmt.Errorf("invalid SCRAM credentials: %w", errInvalidCredentials)
	}

	// The generator is stateless and draws from crypto/rand on every call, so
	// it is safe to share between concurrent authentication attempts: each
	// conversation gets its own freshly generated nonce.
	client.WithNonceGenerator(newNonce)

	return &mechanism{
		algo:   algo,
		client: client,
	}, nil
}

var errInvalidCredentials = errors.New("username or password could not be normalized")

func (m *mechanism) Name() string {
	return m.algo.Name()
}

// Start begins a new SCRAM conversation.  A fresh conversation, and a fresh
// client nonce, is created on every call: the conversation is bound to the
// connection that requested the authentication and is never reused across
// reconnections.
func (m *mechanism) Start(ctx context.Context) (sasl.StateMachine, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	convo := m.client.NewConversation()
	clientFirst, err := convo.Step("")
	if err != nil {
		return nil, nil, fmt.Errorf("%w: could not start the SCRAM conversation", sasl.ErrInvalidChallenge)
	}

	nonce, err := parseClientNonce(clientFirst)
	if err != nil {
		return nil, nil, err
	}

	return &session{convo: convo, nonce: nonce, phase: phaseServerFirst}, []byte(clientFirst), nil
}

func (s *session) Next(ctx context.Context, challenge []byte) (bool, []byte, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}

	failure := func(kind error, reason string) (bool, []byte, error) {
		// Deliberately do not include the challenge, the nonce, the salt or
		// any proof material in the error: those values are sensitive and
		// must never end up in logs or error strings.
		return false, nil, fmt.Errorf("%w: %s", kind, reason)
	}

	switch s.phase {
	case phaseServerFirst:
		// If the broker rejected the credentials outright it replies with a
		// server-final error message instead of a server-first message.
		if strings.HasPrefix(string(challenge), "e=") {
			return failure(sasl.ErrAuthenticationFailed, "the broker rejected the SCRAM authentication")
		}
		if err := validateServerFirstNonce(string(challenge), s.nonce); err != nil {
			return failure(sasl.ErrInvalidChallenge, err.Error())
		}

		s.phase = phaseServerFinal
		response, err := s.convo.Step(string(challenge))
		if err != nil {
			return failure(sasl.ErrInvalidChallenge, "the broker sent an invalid SCRAM challenge")
		}
		return false, []byte(response), nil

	case phaseServerFinal:
		s.phase = phaseDone
		_, err := s.convo.Step(string(challenge))
		if err != nil {
			// The broker rejected the client's proof, or the server-final
			// message was malformed.  Either way the authentication failed.
			if isServerProofError(err) {
				// The server's own proof did not verify: the client cannot
				// trust that the server knows the stored credentials.
				return failure(sasl.ErrServerProofInvalid, "the broker's SCRAM proof could not be verified")
			}
			return failure(sasl.ErrAuthenticationFailed, "the broker could not verify the SCRAM proof")
		}
		if !s.convo.Valid() {
			return failure(sasl.ErrServerProofInvalid, "the broker's SCRAM proof could not be verified")
		}
		return true, nil, nil

	default:
		return failure(sasl.ErrInvalidChallenge, "the SCRAM conversation has already completed")
	}
}

// isServerProofError reports whether err was produced because the server's
// proof did not verify.  The xdg-go/scram library reports this condition with
// a non-typed error; no other failure in the server-final step means the
// client rejected the server, so a matching message is the best available
// signal.  The error text is generated by the library and never contains
// credential or proof material.
func isServerProofError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "server validation failed")
}

// parseClientNonce extracts the client nonce from the client-first message
// produced by the SCRAM conversation.
func parseClientNonce(clientFirst string) (string, error) {
	const marker = ",r="
	i := strings.LastIndex(clientFirst, marker)
	if i < 0 {
		return "", errors.New("could not determine the SCRAM client nonce")
	}
	nonce := clientFirst[i+len(marker):]
	if nonce == "" || strings.ContainsRune(nonce, ',') {
		return "", errors.New("could not determine the SCRAM client nonce")
	}
	return nonce, nil
}

// validateServerFirstNonce checks that the nonce in the server-first message
// extends the client nonce.  RFC 5802 requires the server nonce to concatenate
// the client nonce with a non-empty server-generated value, which makes the
// exchange resistant to replay.  The underlying SCRAM library only checks the
// prefix, so the check is also performed here to reject a server which echoes
// the client nonce back unchanged.
func validateServerFirstNonce(serverFirst, clientNonce string) error {
	first, _, _ := strings.Cut(serverFirst, ",")
	if !strings.HasPrefix(first, "r=") {
		return errors.New("the server-first SCRAM message has no nonce")
	}
	serverNonce := first[len("r="):]
	if !strings.HasPrefix(serverNonce, clientNonce) {
		return errors.New("the server nonce does not extend the client nonce")
	}
	if len(serverNonce) <= len(clientNonce) {
		return errors.New("the server nonce does not extend the client nonce")
	}
	return nil
}
