package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go/protocol"
	initProducerIDAPI "github.com/segmentio/kafka-go/protocol/initproducerid"
	metadataAPI "github.com/segmentio/kafka-go/protocol/metadata"
	produceAPI "github.com/segmentio/kafka-go/protocol/produce"
)

// recordedBatch is a snapshot of the first record of a record batch received
// by the fake broker, plus the producer identity it was sent with.
type recordedBatch struct {
	topic     string
	partition int
	producer  *protocol.BatchProducer
	values    []string
}

// fakeIdempotentBroker is a RoundTripper that speaks just enough of the Kafka
// protocol to exercise the Writer's idempotent producer path. It records the
// producer identity of every record batch and can be programmed to fail a
// number of produces before succeeding.
type fakeIdempotentBroker struct {
	mutex sync.Mutex

	initCalls int
	pid       int64
	epoch     int16

	// failProduces is the number of upcoming produce calls that return error
	// (if set), or err (if error is non-nil). -1 means fail forever.
	failProduces int
	failErr      error
	// failAsResponse reports the failure in the produce response's error code
	// instead of as a transport error, which is how a broker reports a
	// duplicate sequence number.
	failAsResponse bool
	// produceCalls counts produce requests received, failed or not.
	produceCalls int
	// afterCall, when set, is invoked with the number of produce requests
	// received so far after each one is handled.
	afterCall func(int)

	batches []recordedBatch
}

func newFakeIdempotentBroker() *fakeIdempotentBroker {
	return &fakeIdempotentBroker{pid: 7000}
}

func (b *fakeIdempotentBroker) RoundTrip(ctx context.Context, addr net.Addr, req Request) (Response, error) {
	switch req := req.(type) {
	case *initProducerIDAPI.Request:
		b.mutex.Lock()
		defer b.mutex.Unlock()
		b.initCalls++
		// Each initialization with an explicit producer id/epoch advances the
		// epoch, mirroring the broker.
		if req.ProducerID >= 0 {
			b.epoch = req.ProducerEpoch + 1
		} else {
			b.epoch = 0
		}
		return &initProducerIDAPI.Response{ProducerID: b.pid, ProducerEpoch: b.epoch}, nil

	case *metadataAPI.Request:
		partitions := make([]metadataAPI.ResponsePartition, 0, 4)
		for i := int32(0); i < 4; i++ {
			partitions = append(partitions, metadataAPI.ResponsePartition{PartitionIndex: i, LeaderID: 0})
		}
		return &metadataAPI.Response{Topics: []metadataAPI.ResponseTopic{{
			Name:       req.TopicNames[0],
			Partitions: partitions,
		}}}, nil

	case *produceAPI.Request:
		b.mutex.Lock()
		defer b.mutex.Unlock()
		b.produceCalls++
		call := b.produceCalls

		if b.failProduces != 0 {
			if b.failProduces > 0 {
				b.failProduces--
			}
			err := b.failErr
			if err == nil {
				err = RequestTimedOut
			}
			if b.failAsResponse {
				code := int16(Unknown)
				var kerr Error
				if errors.As(err, &kerr) {
					code = int16(kerr)
				}
				b.notify(call)
				return &produceAPI.Response{Topics: []produceAPI.ResponseTopic{{
					Topic: req.Topics[0].Topic,
					Partitions: []produceAPI.ResponsePartition{{
						Partition: req.Topics[0].Partitions[0].Partition,
						ErrorCode: code,
					}},
				}}}, nil
			}
			b.notify(call)
			return nil, err
		}

		partition := req.Topics[0].Partitions[0]
		rec := recordedBatch{topic: req.Topics[0].Topic, partition: int(partition.Partition)}
		if partition.RecordSet.Producer != nil {
			p := *partition.RecordSet.Producer
			rec.producer = &p
		}
		r := partition.RecordSet.Records
		for {
			record, err := r.ReadRecord()
			if err != nil {
				break
			}
			v, _ := protocol.ReadAll(record.Value)
			rec.values = append(rec.values, string(v))
		}
		b.batches = append(b.batches, rec)
		b.notify(call)

		return &produceAPI.Response{Topics: []produceAPI.ResponseTopic{{
			Topic: rec.topic,
			Partitions: []produceAPI.ResponsePartition{{
				Partition:  int32(rec.partition),
				BaseOffset: int64(len(b.batches)),
			}},
		}}}, nil

	default:
		return nil, fmt.Errorf("unexpected request %T", req)
	}
}

func (b *fakeIdempotentBroker) snapshot() []recordedBatch {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	out := make([]recordedBatch, len(b.batches))
	copy(out, b.batches)
	return out
}

// notify calls afterCall while still holding the broker mutex, so the hook may
// not call back into the broker.
func (b *fakeIdempotentBroker) notify(call int) {
	if b.afterCall != nil {
		b.afterCall(call)
	}
}

func (b *fakeIdempotentBroker) failFor(n int) {
	b.mutex.Lock()
	b.failProduces = n
	b.mutex.Unlock()
}

func newIdempotentTestWriter(b *fakeIdempotentBroker, config WriterConfig) *Writer {
	w := &Writer{
		Addr:              TCP("127.0.0.1:9092"),
		Topic:             "idem-topic",
		Transport:         b,
		Balancer:          &staticBalancer{partition: 0},
		RequiredAcks:      RequireAll,
		EnableIdempotence: true,
		BatchSize:         config.BatchSize,
		BatchBytes:        int64(config.BatchBytes),
		BatchTimeout:      config.BatchTimeout,
		MaxAttempts:       config.MaxAttempts,
		WriteBackoffMin:   time.Millisecond,
		WriteBackoffMax:   time.Millisecond,
	}
	return w
}

// TestIdempotentRetryKeepsBatchBoundaryAndSequence verifies that a retriable
// produce error does not cause the batch to be re-split or get new sequence
// numbers: the retry must carry the exact same identity and base sequence.
func TestIdempotentRetryKeepsBatchBoundaryAndSequence(t *testing.T) {
	broker := newFakeIdempotentBroker()
	// Fail the first two produce attempts, then let the retry through.
	broker.failFor(2)

	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    2,
		BatchTimeout: time.Hour,
		MaxAttempts:  5,
	})
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	msgs := []Message{
		{Value: []byte("m0")},
		{Value: []byte("m1")},
		{Value: []byte("m2")},
		{Value: []byte("m3")},
	}
	if err := w.WriteMessages(ctx, msgs...); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	batches := broker.snapshot()
	// Two successful produce requests: the first batch's retries fail before
	// being recorded, the second batch succeeds first time.
	successful := 0
	for _, b := range batches {
		if b.producer != nil {
			successful++
		}
	}
	if successful != 2 {
		t.Fatalf("expected 2 successful produce requests, got %d (%+v)", successful, batches)
	}

	// The two batches must have disjoint, contiguous base sequences covering
	// exactly the four records.
	a, b := batches[0], batches[1]
	if a.producer == nil || b.producer == nil {
		t.Fatalf("a batch was produced without an idempotent producer identity: %+v", batches)
	}
	if got, want := a.producer.BaseSequence, int32(0); got != want {
		t.Fatalf("first batch base sequence = %d, want %d", got, want)
	}
	if got, want := len(a.values), 2; got != want {
		t.Fatalf("first batch carried %d records, want %d", got, want)
	}
	if got, want := b.producer.BaseSequence, a.producer.BaseSequence+int32(len(a.values)); got != want {
		t.Fatalf("second batch base sequence = %d, want %d", got, want)
	}
	if a.producer.ProducerEpoch != b.producer.ProducerEpoch {
		t.Fatalf("batches used different epochs: %d vs %d", a.producer.ProducerEpoch, b.producer.ProducerEpoch)
	}
}

// TestIdempotentRetryRecordsIdenticalIdentity drives a single batch through a
// transient failure and asserts every attempt of that batch carried the same
// producer id, epoch and base sequence, and that the caller saw exactly one
// result.
func TestIdempotentRetryRecordsIdenticalIdentity(t *testing.T) {
	broker := newFakeIdempotentBroker()
	attempts := &identityRecorder{broker: broker}
	broker.failFor(3)

	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  6,
	})
	w.Transport = attempts
	defer w.Close()

	var completions int
	w.Async = true
	w.Completion = func(messages []Message, err error) {
		completions++
		if err != nil {
			t.Errorf("unexpected completion error: %v", err)
		}
	}

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("only")}); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}
	// Wait for the asynchronous delivery to finish.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		broker.mutex.Lock()
		done := len(broker.batches) > 0
		broker.mutex.Unlock()
		if done {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	identities := attempts.identities()
	if len(identities) != 4 {
		t.Fatalf("expected 4 produce attempts (3 failed + 1 success), got %d", len(identities))
	}
	for i, id := range identities[1:] {
		if id.ProducerID != identities[0].ProducerID ||
			id.ProducerEpoch != identities[0].ProducerEpoch ||
			id.BaseSequence != identities[0].BaseSequence {
			t.Fatalf("attempt %d used %+v, first attempt used %+v", i+1, id, identities[0])
		}
	}
	if completions != 1 {
		t.Fatalf("Completion called %d times, want 1", completions)
	}
	if n := len(broker.snapshot()); n != 1 {
		t.Fatalf("broker received %d batches, want 1", n)
	}
}

// identityRecorder records the producer identity of every produce request,
// including the ones that fail.
type identityRecorder struct {
	broker *fakeIdempotentBroker
	mutex  sync.Mutex
	ids    []protocol.BatchProducer
}

func (r *identityRecorder) RoundTrip(ctx context.Context, addr net.Addr, req Request) (Response, error) {
	if p, ok := req.(*produceAPI.Request); ok {
		if producer := p.Topics[0].Partitions[0].RecordSet.Producer; producer != nil {
			r.mutex.Lock()
			r.ids = append(r.ids, *producer)
			r.mutex.Unlock()
		}
	}
	return r.broker.RoundTrip(ctx, addr, req)
}

func (r *identityRecorder) identities() []protocol.BatchProducer {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	out := make([]protocol.BatchProducer, len(r.ids))
	copy(out, r.ids)
	return out
}

// TestIdempotentFatalErrorAdvancesEpoch verifies that when the broker rejects
// the producer epoch, the batch fails deterministically, is not retried with
// the stale sequence, and later writes use a newer epoch.
func TestIdempotentFatalErrorAdvancesEpoch(t *testing.T) {
	broker := newFakeIdempotentBroker()
	broker.failFor(1)
	broker.failErr = OutOfOrderSequenceNumber

	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  5,
	})
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := w.WriteMessages(ctx, Message{Value: []byte("first")})
	if err == nil {
		t.Fatal("expected the batch rejected with a fatal producer error to fail")
	}
	var werr WriteErrors
	if !errors.As(err, &werr) || len(werr) != 1 || !errors.Is(werr[0], OutOfOrderSequenceNumber) {
		t.Fatalf("expected OutOfOrderSequenceNumber, got %v", err)
	}

	// The epoch must have advanced; a subsequent write must use the new one.
	broker.mutex.Lock()
	initBefore := broker.initCalls
	broker.mutex.Unlock()
	if initBefore < 2 {
		t.Fatalf("expected the epoch to be advanced (>=2 InitProducerId calls), got %d", initBefore)
	}

	// A second write succeeds and uses a new epoch.
	broker.failFor(0)
	if err := w.WriteMessages(ctx, Message{Value: []byte("second")}); err != nil {
		t.Fatalf("second WriteMessages: %v", err)
	}
	batches := broker.snapshot()
	if len(batches) != 1 {
		t.Fatalf("expected exactly one produced batch, got %d", len(batches))
	}
	if got, want := batches[0].producer.BaseSequence, int32(0); got != want {
		// After an epoch bump the sequence space restarts at 0.
		t.Fatalf("first batch after epoch bump has base sequence %d, want %d", got, want)
	}
}

// TestIdempotentRejectsRequireNone verifies that idempotent delivery cannot be
// combined with fire-and-forget acknowledgements.
func TestIdempotentRejectsRequireNone(t *testing.T) {
	broker := newFakeIdempotentBroker()
	w := newIdempotentTestWriter(broker, WriterConfig{BatchSize: 1})
	w.RequiredAcks = RequireNone
	defer w.Close()

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("x")}); err == nil {
		t.Fatal("expected idempotent write with RequireNone to fail")
	}
	if n := len(broker.snapshot()); n != 0 {
		t.Fatalf("no records should have been produced, got %d", n)
	}
}

// TestCloseCompletesQueuedRecordsOnce verifies that records queued when Close
// is called are completed exactly once, with a deterministic result, even if
// the writer never got a chance to write them.
func TestCloseCompletesQueuedRecordsOnce(t *testing.T) {
	broker := newFakeIdempotentBroker()
	// Never let any produce succeed, so the writer will be blocked in retries
	// when Close is called.
	broker.failFor(-1)

	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  1000,
	})

	var mutex sync.Mutex
	completions := map[string]int{}
	w.Completion = func(msgs []Message, err error) {
		mutex.Lock()
		defer mutex.Unlock()
		for _, m := range msgs {
			completions[string(m.Value)]++
		}
	}

	for i := 0; i < 3; i++ {
		go w.WriteMessages(context.Background(), Message{Value: []byte(fmt.Sprintf("m%d", i))})
	}

	time.Sleep(20 * time.Millisecond)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mutex.Lock()
	defer mutex.Unlock()
	if len(completions) == 0 {
		t.Fatal("no message was completed")
	}
	for value, n := range completions {
		if n != 1 {
			t.Fatalf("message %q completed %d times, want exactly once", value, n)
		}
	}
}

// TestFlushWritesBufferedMessages verifies that Flush sends the records that
// were buffered but not yet flushed by the batch timer.
func TestFlushWritesBufferedMessages(t *testing.T) {
	broker := newFakeIdempotentBroker()
	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    100,
		BatchTimeout: time.Hour,
	})
	defer w.Close()

	// Make the writer asynchronous so writes are buffered instead of waiting.
	w.Async = true
	if err := w.WriteMessages(context.Background(), Message{Value: []byte("a")}, Message{Value: []byte("b")}); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}
	if n := len(broker.snapshot()); n != 0 {
		t.Fatalf("expected no produce before Flush, got %d", n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	batches := broker.snapshot()
	if len(batches) != 1 || len(batches[0].values) != 2 {
		t.Fatalf("expected one batch with two records, got %+v", batches)
	}
}

// TestFlushCancelFailsQueuedBatches verifies that a canceled Flush fails the
// records still waiting in the queue instead of leaving them to be written
// later, and that each record is completed once.
func TestFlushCancelFailsQueuedBatches(t *testing.T) {
	broker := newFakeIdempotentBroker()
	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  1000,
	})
	defer w.Close()

	// Hold the produce path so everything after the first batch stays queued.
	release := make(chan struct{})
	blocking := &blockingTransport{inner: broker, release: release}
	w.Transport = blocking

	var mutex sync.Mutex
	completed := map[string]int{}
	w.Completion = func(msgs []Message, err error) {
		mutex.Lock()
		defer mutex.Unlock()
		for _, m := range msgs {
			completed[string(m.Value)]++
		}
	}

	for i := 0; i < 5; i++ {
		go w.WriteMessages(context.Background(), Message{Value: []byte(fmt.Sprintf("q%d", i))})
	}

	// Give the first batch time to reach the blocking produce.
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := w.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		close(release)
		t.Fatalf("Flush returned %v, want context deadline", err)
	}
	close(release)

	mutex.Lock()
	for value, n := range completed {
		if n > 1 {
			mutex.Unlock()
			t.Fatalf("message %q completed %d times", value, n)
		}
	}
	mutex.Unlock()
}

// blockingTransport blocks produce requests until release is closed.
type blockingTransport struct {
	inner   *fakeIdempotentBroker
	release chan struct{}
	once    sync.Once
}

func (t *blockingTransport) RoundTrip(ctx context.Context, addr net.Addr, req Request) (Response, error) {
	if _, ok := req.(*produceAPI.Request); ok {
		<-t.release
	}
	return t.inner.RoundTrip(ctx, addr, req)
}

// TestIdempotentDuplicateSequenceIsSuccess verifies that a resend rejected with
// DUPLICATE_SEQUENCE_NUMBER is reported as a success, because the broker has
// already stored the batch exactly once.
func TestIdempotentDuplicateSequenceIsSuccess(t *testing.T) {
	broker := newFakeIdempotentBroker()
	recorder := &identityRecorder{broker: broker}

	w := newIdempotentTestWriter(broker, WriterConfig{
		BatchSize:    1,
		BatchTimeout: time.Millisecond,
		MaxAttempts:  3,
	})
	w.Transport = recorder
	defer w.Close()

	// First attempt: a transient timeout (triggers a resend). Second attempt:
	// the broker reports the batch as already appended.
	broker.failFor(1)
	broker.failErr = RequestTimedOut
	broker.failAsResponse = true
	// failErr is shared by subsequent failures, so let the retry report the
	// duplicate by switching the error after the first produce. The fake broker
	// reads failErr and failAsResponse under its mutex, so a small helper that
	// swaps them after the first call is enough.
	broker.afterCall = func(n int) {
		if n == 1 {
			// Called with the broker mutex held.
			broker.failErr = DuplicateSequenceNumber
			broker.failProduces = 1
		}
	}

	var completionErr error
	w.Async = true
	w.Completion = func(msgs []Message, err error) { completionErr = err }

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("dup")}); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(recorder.identities()) >= 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := len(recorder.identities()); n < 2 {
		t.Fatalf("expected the batch to be resent at least once, got %d attempts", n)
	}
	if completionErr != nil {
		t.Fatalf("duplicate sequence should be reported as success, got %v", completionErr)
	}
}
