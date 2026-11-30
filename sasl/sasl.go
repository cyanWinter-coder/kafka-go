package sasl

import (
	"context"
	"errors"
)

type ctxKey struct{}

// ErrAuthenticationFailed indicates that the server rejected the client's
// credentials or could not verify the client's proof.  Mechanisms return
// errors which wrap this value so that callers can distinguish an
// authentication rejection from network or protocol failures.
var ErrAuthenticationFailed = errors.New("authentication failed")

// ErrServerProofInvalid indicates that the server's own proof could not be
// verified by the client.  Unlike ErrAuthenticationFailed, which means the
// server rejected the client, this means the client rejected the server:
// either the server does not know the stored credentials, or the exchange was
// tampered with.  Authentication must be aborted and the connection must not
// be used.
var ErrServerProofInvalid = errors.New("server proof verification failed")

// ErrInvalidChallenge indicates that the server sent a challenge which the
// mechanism could not parse or validate (for example a malformed message,
// a nonce which does not extend the client nonce, or a downgrade attempt).
// This is an authentication failure, not a network failure.
var ErrInvalidChallenge = errors.New("invalid server challenge")

// Mechanism implements the SASL state machine for a particular mode of
// authentication.  It is used by the kafka.Dialer to perform the SASL
// handshake.
//
// A Mechanism must be re-usable and safe for concurrent access by multiple
// goroutines.  An authentication attempt is bound to a single connection:
// the StateMachine returned by Start is only valid for the connection that
// initiated it, and a reconnect must start over from mechanism negotiation
// with a StateMachine created by a fresh call to Start.  Mechanisms must
// therefore not carry any per-attempt state (such as a client nonce) across
// calls to Start, and must produce a fresh random nonce for every attempt.
type Mechanism interface {
	// Name returns the identifier for this SASL mechanism.  This string will be
	// passed to the SASL handshake request and much match one of the mechanisms
	// supported by Kafka.
	Name() string

	// Start begins SASL authentication. It returns an authentication state
	// machine and "initial response" data (if required by the selected
	// mechanism). A non-nil error causes the client to abort the authentication
	// attempt.
	//
	// A nil ir value is different from a zero-length value. The nil value
	// indicates that the selected mechanism does not use an initial response,
	// while a zero-length value indicates an empty initial response, which must
	// be sent to the server.
	Start(ctx context.Context) (sess StateMachine, ir []byte, err error)
}

// StateMachine implements the SASL challenge/response flow for a single SASL
// handshake.  A StateMachine will be created by the Mechanism per connection,
// so it does not need to be safe for concurrent access by multiple goroutines.
//
// Once the StateMachine is created by the Mechanism, the caller loops by
// passing the server's response into Next and then sending Next's returned
// bytes to the server.  Eventually either Next will indicate that the
// authentication has been successfully completed via the done return value, or
// it will indicate that the authentication failed by returning a non-nil error.
type StateMachine interface {
	// Next continues challenge-response authentication. A non-nil error
	// indicates that the client should abort the authentication attempt.  If
	// the client has been successfully authenticated, then the done return
	// value will be true.
	Next(ctx context.Context, challenge []byte) (done bool, response []byte, err error)
}

// Metadata contains additional data for performing SASL authentication.
type Metadata struct {
	// Host is the address of the broker the authentication will be
	// performed on.
	Host string
	Port int
}

// WithMetadata returns a copy of the context with associated Metadata.
func WithMetadata(ctx context.Context, m *Metadata) context.Context {
	return context.WithValue(ctx, ctxKey{}, m)
}

// MetadataFromContext retrieves the Metadata from the context.
func MetadataFromContext(ctx context.Context) *Metadata {
	m, _ := ctx.Value(ctxKey{}).(*Metadata)
	return m
}
