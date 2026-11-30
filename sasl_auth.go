package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/sasl"
)

// saslExchanger abstracts the connection primitives needed to run a SASL
// handshake and challenge/response exchange.  It is implemented both by the
// legacy kafka.Conn type and by protocol.Conn so that both connection paths
// run the exact same authentication state machine and apply the same error
// classification.
//
// An exchange is bound to a single connection: it must start with the SASL
// handshake (mechanism negotiation) and can never continue a previous
// exchange, even if the previous one was interrupted by a disconnect.
type saslExchanger interface {
	// Handshake negotiates the SASL mechanism with the broker.
	Handshake(mechanism string) error

	// Authenticate sends a single SASL token to the broker and returns the
	// next token sent back by the broker.
	Authenticate(data []byte) ([]byte, error)

	// Close closes the underlying connection.  It is used to unblock an
	// exchange that is stalled on the network when its context is canceled.
	Close() error
}

// connSASLExchanger adapts the legacy kafka.Conn connection type.
type connSASLExchanger struct {
	conn *Conn
}

func (e connSASLExchanger) Handshake(mechanism string) error {
	return e.conn.saslHandshake(mechanism)
}

func (e connSASLExchanger) Authenticate(data []byte) ([]byte, error) {
	return e.conn.saslAuthenticate(data)
}

func (e connSASLExchanger) Close() error {
	return e.conn.Close()
}

// protocolSASLExchanger adapts the protocol.Conn connection type.
type protocolSASLExchanger struct {
	conn *protocol.Conn
}

func (e protocolSASLExchanger) Handshake(mechanism string) error {
	return saslHandshakeRoundTrip(e.conn, mechanism)
}

func (e protocolSASLExchanger) Authenticate(data []byte) ([]byte, error) {
	return saslAuthenticateRoundTrip(e.conn, data)
}

func (e protocolSASLExchanger) Close() error {
	return e.conn.Close()
}

// authenticateSASLConnection performs all of the required requests to
// authenticate a single connection.  A nil error indicates successful
// authentication; in that case the caller may start sending requests on the
// connection.  If a non-nil error is returned, the authentication attempt
// failed and the connection must not be used or resurfaced: a reconnection
// has to start over from mechanism negotiation.
//
// The function guarantees a single, connection-bound authentication attempt:
//
//   - It always begins with the SASL handshake, so a reconnect negotiates the
//     mechanism again instead of resuming a previous exchange.
//   - It calls Start on the mechanism exactly once, which gives the mechanism
//     the opportunity to create a fresh state machine and a fresh random
//     client nonce.  State machine values are never cached or reused.
//   - On failure, the returned error distinguishes an authentication
//     rejection (which wraps SASLAuthenticationFailed), an unsupported
//     mechanism (which wraps UnsupportedSASLMechanism), and cancellation
//     (which returns the context's error), from plain network failures.
//
// The v0 SASL handshake path, where challenge/response payloads are exchanged
// as opaque bytes on the wire, is preserved: the exchanger is responsible for
// choosing the wire format from the negotiated handshake version.
func authenticateSASLConnection(ctx context.Context, mechanism sasl.Mechanism, ex saslExchanger) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// If the context is canceled while the exchange is blocked on the
	// network, closing the connection unblocks the pending I/O.  The close is
	// skipped once the attempt has finished so that a context cancellation
	// racing with a successful authentication does not tear down a connection
	// that the caller is about to use.
	var (
		lock     sync.Mutex
		finished bool
	)
	stop := context.AfterFunc(ctx, func() {
		lock.Lock()
		if !finished {
			_ = ex.Close()
		}
		lock.Unlock()
	})
	defer func() {
		lock.Lock()
		finished = true
		lock.Unlock()
		stop()
	}()

	if err := ex.Handshake(mechanism.Name()); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}

	sess, state, err := mechanism.Start(ctx)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return classifySASLError(fmt.Errorf("could not start the SASL authentication process: %w", err))
	}

	for completed := false; !completed; {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		challenge, err := ex.Authenticate(state)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// The broker may communicate a failed exchange by closing
				// the connection mid-flight (esp. in the case where opaque
				// SASL data is passed over the wire since there is no
				// protocol info).  A truncated SASL frame is indistinguishable
				// from a rejected exchange, so report an authentication
				// failure instead of leaking the raw transport error.
				return classifySASLError(fmt.Errorf("%w: the broker closed the connection during the SASL exchange", sasl.ErrAuthenticationFailed))
			}
			return classifySASLError(err)
		}

		completed, state, err = sess.Next(ctx, challenge)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			// A rejected challenge or an invalid server proof means the
			// broker refused to authenticate the client.  It must not be
			// reported as a transport failure.
			return classifySASLError(err)
		}
		if !completed && ctx.Err() != nil {
			return ctx.Err()
		}
	}

	// Treat a cancellation that raced with the last exchange step as a
	// cancellation rather than a successful authentication.
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

// classifySASLError normalizes errors returned by a SASL mechanism and by the
// SASL authenticate exchange.  Errors which represent an authentication
// decision by either side are wrapped with the kafka SASLAuthenticationFailed
// error code and the corresponding sasl sentinel, so callers can distinguish
// an authentication rejection from a network or protocol failure regardless
// of which layer they inspect:
//
//   - an unsupported mechanism keeps its UnsupportedSASLMechanism code;
//   - a rejected client proof (or a broker which closed the connection) wraps
//     SASLAuthenticationFailed and sasl.ErrAuthenticationFailed;
//   - a server proof which the client could not verify wraps
//     SASLAuthenticationFailed and sasl.ErrServerProofInvalid, and is never
//     reported as a success.
func classifySASLError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, UnsupportedSASLMechanism) {
		return err
	}

	if errors.Is(err, sasl.ErrAuthenticationFailed) ||
		errors.Is(err, sasl.ErrInvalidChallenge) ||
		errors.Is(err, sasl.ErrServerProofInvalid) {
		if errors.Is(err, SASLAuthenticationFailed) {
			return err
		}
		return fmt.Errorf("%w: %w", SASLAuthenticationFailed, err)
	}

	if errors.Is(err, SASLAuthenticationFailed) {
		// The broker reported an authentication failure without any
		// mechanism-level detail (for example an error code carried by a
		// SaslAuthenticate response).  Keep the original error but make the
		// mechanism sentinel detectable as well.
		return fmt.Errorf("%w: %w", err, sasl.ErrAuthenticationFailed)
	}

	return err
}
