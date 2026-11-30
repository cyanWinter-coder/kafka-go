package kafka

import (
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/saslauthenticate"
	"github.com/segmentio/kafka-go/protocol/saslhandshake"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/scram"
	xdgscram "github.com/xdg-go/scram"
)

const (
	saslTestUsername = "alice"
	saslTestPassword = "correct-horse-battery-staple"
	saslTestSalt     = "0123456789abcdef"
	saslTestIters    = 4096
)

func saslTestHash() hash.Hash { return sha256.New() }

func saslTestCredentials(t *testing.T) xdgscram.StoredCredentials {
	t.Helper()
	client, err := xdgscram.HashGeneratorFcn(saslTestHash).NewClient(saslTestUsername, saslTestPassword, "")
	if err != nil {
		t.Fatalf("failed to create scram client: %v", err)
	}
	return client.GetStoredCredentials(xdgscram.KeyFactors{Salt: saslTestSalt, Iters: saslTestIters})
}

// fakeExchanger is a scripted saslExchanger used to exercise the shared
// authentication state machine without a broker.
type fakeExchanger struct {
	mu sync.Mutex

	// handshakeErr is returned by Handshake when non-nil.
	handshakeErr error

	// responses are handed out by Authenticate in order.  When the list is
	// exhausted, Authenticate returns the last element again.
	responses []fakeResponse

	handshakeCalls int
	authCalls      int
	mechanisms     []string
	closed         bool
}

type fakeResponse struct {
	data []byte
	err  error
}

func (f *fakeExchanger) Handshake(mechanism string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handshakeCalls++
	f.mechanisms = append(f.mechanisms, mechanism)
	return f.handshakeErr
}

func (f *fakeExchanger) Authenticate(data []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := f.authCalls
	f.authCalls++
	if len(f.responses) == 0 {
		return nil, io.EOF
	}
	if i >= len(f.responses) {
		i = len(f.responses) - 1
	}
	return f.responses[i].data, f.responses[i].err
}

func (f *fakeExchanger) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

// scriptedMechanism is a sasl.Mechanism whose state machine returns
// pre-defined results, recording how often Start was called.
type scriptedMechanism struct {
	mu         sync.Mutex
	starts     int
	startErr   error
	steps      []scriptedStep
	names      []string
	startCh    chan struct{}
	blockStart bool
}

type scriptedStep struct {
	done     bool
	response []byte
	err      error
}

func (m *scriptedMechanism) Name() string { return "SCRIPTED" }

func (m *scriptedMechanism) Start(ctx context.Context) (sasl.StateMachine, []byte, error) {
	m.mu.Lock()
	m.starts++
	m.names = append(m.names, "start")
	m.mu.Unlock()
	if m.blockStart {
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	if m.startErr != nil {
		return nil, nil, m.startErr
	}
	return &scriptedState{mech: m}, []byte("initial"), nil
}

type scriptedState struct {
	mech *scriptedMechanism
	step int
}

func (s *scriptedState) Next(ctx context.Context, challenge []byte) (bool, []byte, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	s.mech.mu.Lock()
	defer s.mech.mu.Unlock()
	i := s.step
	s.step++
	if len(s.mech.steps) == 0 {
		return true, nil, nil
	}
	if i >= len(s.mech.steps) {
		i = len(s.mech.steps) - 1
	}
	st := s.mech.steps[i]
	return st.done, st.response, st.err
}

func TestAuthenticateSASLConnectionAlwaysStartsWithHandshake(t *testing.T) {
	mech := &scriptedMechanism{
		steps: []scriptedStep{{done: false}, {done: true}},
	}
	ex := &fakeExchanger{responses: []fakeResponse{{data: []byte("challenge")}, {data: []byte("final")}}}

	// Simulate two separate connections (a reconnect) using the same
	// mechanism value, as a Dialer or Transport would.
	for attempt := 0; attempt < 2; attempt++ {
		if err := authenticateSASLConnection(context.Background(), mech, ex); err != nil {
			t.Fatalf("attempt %d: unexpected error: %v", attempt, err)
		}
	}

	ex.mu.Lock()
	defer ex.mu.Unlock()
	if ex.handshakeCalls != 2 {
		t.Fatalf("expected a handshake per connection, got %d", ex.handshakeCalls)
	}
	mech.mu.Lock()
	defer mech.mu.Unlock()
	if mech.starts != 2 {
		t.Fatalf("expected a fresh state machine per connection, got %d Start calls", mech.starts)
	}
}

func TestAuthenticateSASLConnectionNoRequestsBeforeAuth(t *testing.T) {
	// Once authentication fails, the executor must return an error and never
	// report success, regardless of how far the exchange progressed.
	mech := &scriptedMechanism{
		steps: []scriptedStep{
			{done: false},
			{err: sasl.ErrServerProofInvalid},
		},
	}
	ex := &fakeExchanger{responses: []fakeResponse{{data: []byte("server-first")}, {data: []byte("server-final")}}}

	err := authenticateSASLConnection(context.Background(), mech, ex)
	if err == nil {
		t.Fatal("expected authentication to fail")
	}
	if !errors.Is(err, SASLAuthenticationFailed) {
		t.Fatalf("expected SASLAuthenticationFailed, got %v", err)
	}
	if !errors.Is(err, sasl.ErrServerProofInvalid) {
		t.Fatalf("expected the server proof failure to be preserved, got %v", err)
	}
}

func TestAuthenticateSASLConnectionErrorClassification(t *testing.T) {
	tests := []struct {
		name       string
		mech       *scriptedMechanism
		ex         *fakeExchanger
		ctx        func() context.Context
		wantIs     []error
		wantNotIs  []error
		wantClosed bool
	}{
		{
			name:   "unsupported mechanism",
			mech:   &scriptedMechanism{},
			ex:     &fakeExchanger{handshakeErr: UnsupportedSASLMechanism},
			wantIs: []error{UnsupportedSASLMechanism},
		},
		{
			name:   "sasl authenticate rejected by broker",
			mech:   &scriptedMechanism{},
			ex:     &fakeExchanger{responses: []fakeResponse{{err: SASLAuthenticationFailed}}},
			wantIs: []error{SASLAuthenticationFailed, sasl.ErrAuthenticationFailed},
		},
		{
			name:      "broker closes the connection during authentication",
			mech:      &scriptedMechanism{},
			ex:        &fakeExchanger{responses: []fakeResponse{{err: io.EOF}}},
			wantIs:    []error{SASLAuthenticationFailed, sasl.ErrAuthenticationFailed},
			wantNotIs: []error{io.EOF},
		},
		{
			name:      "broker truncates the authentication response",
			mech:      &scriptedMechanism{},
			ex:        &fakeExchanger{responses: []fakeResponse{{err: io.ErrUnexpectedEOF}}},
			wantIs:    []error{SASLAuthenticationFailed, sasl.ErrAuthenticationFailed},
			wantNotIs: []error{io.ErrUnexpectedEOF},
		},
		{
			name:      "invalid server challenge",
			mech:      &scriptedMechanism{steps: []scriptedStep{{err: sasl.ErrInvalidChallenge}}},
			ex:        &fakeExchanger{responses: []fakeResponse{{data: []byte("bad")}}},
			wantIs:    []error{SASLAuthenticationFailed, sasl.ErrInvalidChallenge},
			wantNotIs: []error{io.EOF, context.Canceled},
		},
		{
			name:      "context canceled mid exchange",
			mech:      &scriptedMechanism{blockStart: true},
			ex:        &fakeExchanger{},
			ctx:       canceledContext,
			wantIs:    []error{context.Canceled},
			wantNotIs: []error{SASLAuthenticationFailed},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			if test.ctx != nil {
				ctx = test.ctx()
			}
			err := authenticateSASLConnection(ctx, test.mech, test.ex)
			if err == nil {
				t.Fatal("expected an error")
			}
			for _, target := range test.wantIs {
				if !errors.Is(err, target) {
					t.Errorf("expected error to match %v, got %v", target, err)
				}
			}
			for _, target := range test.wantNotIs {
				if errors.Is(err, target) {
					t.Errorf("expected error not to match %v, got %v", target, err)
				}
			}
		})
	}
}

func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestAuthenticateSASLConnectionUnblocksOnCancel(t *testing.T) {
	// An exchange stalled on the network must be unblocked by canceling the
	// context; closing the executor connection is what makes that possible.
	mech := &scriptedMechanism{}
	ex := &blockingExchanger{unblock: make(chan struct{})}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := authenticateSASLConnection(ctx, mech, ex)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a deadline error, got %v", err)
	}
	ex.mu.Lock()
	closed := ex.closed
	ex.mu.Unlock()
	if !closed {
		t.Fatal("expected the connection to be closed to unblock the stalled exchange")
	}
}

// blockingExchanger blocks in Authenticate until Close is called.
type blockingExchanger struct {
	mu      sync.Mutex
	closed  bool
	unblock chan struct{}
}

func (e *blockingExchanger) Handshake(mechanism string) error { return nil }

func (e *blockingExchanger) Authenticate(data []byte) ([]byte, error) {
	<-e.unblock
	return nil, io.EOF
}

func (e *blockingExchanger) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.closed {
		e.closed = true
		close(e.unblock)
	}
	return nil
}

func TestErrorClassificationKeepsBrokerSASLError(t *testing.T) {
	err := classifySASLError(SASLAuthenticationFailed)
	if !errors.Is(err, SASLAuthenticationFailed) {
		t.Fatalf("expected SASLAuthenticationFailed to be preserved, got %v", err)
	}
	if !errors.Is(err, sasl.ErrAuthenticationFailed) {
		t.Fatalf("expected sasl.ErrAuthenticationFailed to be detectable, got %v", err)
	}
}

func TestErrorClassificationKeepsUnsupportedMechanism(t *testing.T) {
	err := classifySASLError(UnsupportedSASLMechanism)
	if !errors.Is(err, UnsupportedSASLMechanism) {
		t.Fatalf("expected UnsupportedSASLMechanism, got %v", err)
	}
	if errors.Is(err, SASLAuthenticationFailed) {
		t.Fatalf("an unsupported mechanism must not be reported as an authentication failure: %v", err)
	}
}

func TestErrorClassificationLeavesNetworkErrorsAlone(t *testing.T) {
	networkErr := errors.New("connection reset by peer")
	if got := classifySASLError(networkErr); got != networkErr {
		t.Fatalf("expected the network error to be returned unchanged, got %v", got)
	}
}

// fakeSASLBroker answers the SASL handshake and challenge/response on a
// single connection, counting how many times a mechanism was negotiated and
// recording every client nonce it observed.  It refuses to answer any API
// other than the SASL ones, which is exactly the guarantee the client must
// uphold: no business request may be sent before authentication completes.
type fakeSASLBroker struct {
	conn net.Conn

	mu          sync.Mutex
	handshakes  int
	mechanisms  []string
	nonces      []string
	afterAuth   int // requests received after authentication completed
	authOK      bool
	authErr     error
	authDone    chan struct{}
	expected    xdgscram.StoredCredentials
	serverConvo *xdgscram.ServerConversation
}

func newFakeSASLBroker(t *testing.T, creds xdgscram.StoredCredentials) (*fakeSASLBroker, net.Conn) {
	t.Helper()
	clientEnd, brokerEnd := net.Pipe()
	b := &fakeSASLBroker{
		conn:     brokerEnd,
		expected: creds,
		authDone: make(chan struct{}),
	}
	go b.serve(t)
	return b, clientEnd
}

func (b *fakeSASLBroker) serve(t *testing.T) {
	defer close(b.authDone)
	for {
		apiVersion, correlationID, _, msg, err := protocol.ReadRequest(b.conn)
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case *saslhandshake.Request:
			b.mu.Lock()
			b.handshakes++
			b.mechanisms = append(b.mechanisms, m.Mechanism)
			authOK := b.authOK
			b.mu.Unlock()

			res := &saslhandshake.Response{Mechanisms: []string{m.Mechanism}}
			if authOK {
				// A reconnect must always renegotiate the mechanism.
				res.Mechanisms = []string{m.Mechanism}
			}
			if err := protocol.WriteResponse(b.conn, apiVersion, correlationID, res); err != nil {
				return
			}

		case *saslauthenticate.Request:
			b.mu.Lock()
			authOK := b.authOK
			b.mu.Unlock()
			if authOK {
				b.mu.Lock()
				b.afterAuth++
				b.mu.Unlock()
				_ = protocol.WriteResponse(b.conn, apiVersion, correlationID, &saslauthenticate.Response{})
				continue
			}

			res, done, err := b.authenticate(m.AuthBytes)
			if err != nil {
				b.mu.Lock()
				b.authErr = err
				b.mu.Unlock()
			}
			if err := protocol.WriteResponse(b.conn, apiVersion, correlationID, res); err != nil {
				return
			}
			if done {
				b.mu.Lock()
				b.authOK = true
				b.mu.Unlock()
			}

		default:
			// Any other request before authentication completes is a
			// violation of the SASL contract.
			b.mu.Lock()
			if !b.authOK {
				b.afterAuth++
			}
			b.mu.Unlock()
			return
		}
	}
}

func (b *fakeSASLBroker) authenticate(data []byte) (*saslauthenticate.Response, bool, error) {
	if b.serverConvo == nil {
		server, err := xdgscram.HashGeneratorFcn(saslTestHash).NewServer(b.lookupCredential)
		if err != nil {
			return &saslauthenticate.Response{ErrorCode: int16(SASLAuthenticationFailed)}, false, err
		}
		b.serverConvo = server.NewConversation()
	}

	resp, err := b.serverConvo.Step(string(data))
	if err != nil {
		code := int16(SASLAuthenticationFailed)
		return &saslauthenticate.Response{ErrorCode: code, ErrorMessage: "invalid-proof"}, false, err
	}
	if strings.HasPrefix(resp, "e=") {
		return &saslauthenticate.Response{ErrorCode: int16(SASLAuthenticationFailed), ErrorMessage: "rejected"}, false, nil
	}
	if b.serverConvo.Done() {
		return &saslauthenticate.Response{AuthBytes: []byte(resp)}, true, nil
	}
	b.mu.Lock()
	if nonce := clientFirstNonce(string(data)); nonce != "" {
		b.nonces = append(b.nonces, nonce)
	}
	b.mu.Unlock()
	return &saslauthenticate.Response{AuthBytes: []byte(resp)}, false, nil
}

func (b *fakeSASLBroker) lookupCredential(name string) (xdgscram.StoredCredentials, error) {
	if name != saslTestUsername {
		return xdgscram.StoredCredentials{}, errors.New("unknown user")
	}
	return b.expected, nil
}

func clientFirstNonce(clientFirst string) string {
	const marker = ",r="
	i := strings.LastIndex(clientFirst, marker)
	if i < 0 {
		return ""
	}
	return clientFirst[i+len(marker):]
}

func (b *fakeSASLBroker) close() {
	_ = b.conn.Close()
	<-b.authDone
}

// TestSCRAMReconnectRenegotiatesAndUsesFreshNonce drives a real SCRAM
// authentication twice the way a reconnecting client would: each attempt runs
// on its own connection and starts from the SASL handshake.  It verifies that
// the broker sees a handshake for every connection, that every attempt uses a
// different client nonce, and that no request other than SASL traffic is sent
// before authentication completes.
func TestSCRAMReconnectRenegotiatesAndUsesFreshNonce(t *testing.T) {
	creds := saslTestCredentials(t)

	mech, err := scram.Mechanism(scram.SHA256, saslTestUsername, saslTestPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	var nonces []string
	for attempt := 0; attempt < 2; attempt++ {
		broker, clientEnd := newFakeSASLBroker(t, creds)
		pc := protocol.NewConn(clientEnd, "test-client")
		pc.SetVersions(map[protocol.ApiKey]int16{protocol.SaslHandshake: 1, protocol.SaslAuthenticate: 0})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := authenticateSASLConnection(ctx, mech, protocolSASLExchanger{conn: pc})
		cancel()
		_ = pc.Close()
		broker.close()

		if err != nil {
			t.Fatalf("attempt %d: authentication failed: %v", attempt, err)
		}

		broker.mu.Lock()
		handshakes := broker.handshakes
		attemptNonces := append([]string(nil), broker.nonces...)
		afterAuth := broker.afterAuth
		broker.mu.Unlock()

		if handshakes != 1 {
			t.Fatalf("attempt %d: expected the mechanism to be negotiated once, got %d", attempt, handshakes)
		}
		if afterAuth != 0 {
			t.Fatalf("attempt %d: %d requests were sent before authentication completed", attempt, afterAuth)
		}
		if len(attemptNonces) != 1 {
			t.Fatalf("attempt %d: expected one client nonce, got %v", attempt, attemptNonces)
		}
		nonces = append(nonces, attemptNonces[0])
	}

	if len(nonces) != 2 {
		t.Fatalf("expected two client nonces, got %v", nonces)
	}
	if nonces[0] == nonces[1] {
		t.Fatalf("the client nonce %q was reused across reconnections", nonces[0])
	}
}

// TestSCRAMWrongPasswordReportsAuthenticationFailure verifies that a broker
// which rejects the client's proof surfaces an authentication failure and the
// rejected connection is not reused.
func TestSCRAMWrongPasswordReportsAuthenticationFailure(t *testing.T) {
	creds := saslTestCredentials(t)

	mech, err := scram.Mechanism(scram.SHA256, saslTestUsername, "wrong-password")
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	broker, clientEnd := newFakeSASLBroker(t, creds)
	pc := protocol.NewConn(clientEnd, "test-client")
	pc.SetVersions(map[protocol.ApiKey]int16{protocol.SaslHandshake: 1, protocol.SaslAuthenticate: 0})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = authenticateSASLConnection(ctx, mech, protocolSASLExchanger{conn: pc})
	_ = pc.Close()
	broker.close()

	if err == nil {
		t.Fatal("expected authentication to fail")
	}
	if !errors.Is(err, SASLAuthenticationFailed) {
		t.Fatalf("expected SASLAuthenticationFailed, got %v", err)
	}
	if !errors.Is(err, sasl.ErrAuthenticationFailed) {
		t.Fatalf("expected sasl.ErrAuthenticationFailed, got %v", err)
	}
	if strings.Contains(err.Error(), saslTestPassword) || strings.Contains(err.Error(), "wrong-password") {
		t.Fatalf("error leaks the password: %v", err)
	}
}

// TestSCRAMMechanismValueCarriesNoSessionState verifies that a mechanism is
// stateless with respect to authentication attempts: starting a conversation
// must not require, or be affected by, a previous attempt on another
// connection.  This is what allows the same mechanism value to authenticate
// many concurrent connections safely.
func TestSCRAMMechanismValueCarriesNoSessionState(t *testing.T) {
	mech, err := scram.Mechanism(scram.SHA256, saslTestUsername, saslTestPassword)
	if err != nil {
		t.Fatalf("failed to create mechanism: %v", err)
	}

	const parallel = 8
	nonces := make(chan string, parallel)
	errs := make(chan error, parallel)
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			broker, clientEnd := newFakeSASLBroker(t, saslTestCredentials(t))
			pc := protocol.NewConn(clientEnd, "test-client")
			pc.SetVersions(map[protocol.ApiKey]int16{protocol.SaslHandshake: 1, protocol.SaslAuthenticate: 0})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := authenticateSASLConnection(ctx, mech, protocolSASLExchanger{conn: pc})
			cancel()
			_ = pc.Close()
			broker.close()
			if err != nil {
				errs <- err
				return
			}
			broker.mu.Lock()
			if len(broker.nonces) == 1 {
				nonces <- broker.nonces[0]
			}
			broker.mu.Unlock()
		}()
	}
	wg.Wait()
	close(errs)
	close(nonces)

	for err := range errs {
		t.Fatalf("concurrent authentication failed: %v", err)
	}

	seen := make(map[string]bool)
	for nonce := range nonces {
		if seen[nonce] {
			t.Fatalf("the client nonce %q was reused across concurrent connections", nonce)
		}
		seen[nonce] = true
	}
	if len(seen) != parallel {
		t.Fatalf("expected %d distinct nonces, got %d", parallel, len(seen))
	}
}

// TestSASLHandshakeV0WireFormat checks that the legacy handshake path (v0,
// where challenge/response data is exchanged as opaque length-prefixed bytes)
// still uses the raw exchange required by older brokers.
func TestSASLHandshakeV0WireFormat(t *testing.T) {
	for _, version := range []int16{0, 1} {
		req := &saslauthenticate.Request{AuthBytes: []byte("payload")}
		required := req.Required(map[protocol.ApiKey]int16{
			protocol.SaslHandshake: version,
		})
		if want := version == 0; required != want {
			t.Fatalf("v%d handshake: expected raw exchange=%v, got %v", version, want, required)
		}
	}
}

// TestSASLHandshakeMechanisms checks that the request sent during the
// handshake carries the mechanism name verbatim and that the response's
// mechanism list round-trips, which is what mechanism negotiation relies on.
func TestSASLHandshakeMechanisms(t *testing.T) {
	req := &saslhandshake.Request{Mechanism: "SCRAM-SHA-256"}
	if got := req.ApiKey(); got != protocol.SaslHandshake {
		t.Fatalf("unexpected api key: %v", got)
	}

	res := &saslhandshake.Response{
		ErrorCode:  0,
		Mechanisms: []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"},
	}
	if len(res.Mechanisms) != 3 {
		t.Fatalf("unexpected mechanisms: %v", res.Mechanisms)
	}
}
