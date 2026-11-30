package kafka

import (
	"context"
	"errors"
	"io"
	"strconv"
	"testing"
	"time"
)

const (
	mockTestTimeout = 10 * time.Second
	mockTestMaxWait = 50 * time.Millisecond
	mockTestBackoff = 10 * time.Millisecond
)

func newMockReader(t *testing.T, b *mockBroker, topic string, partition int, queueCap int) *Reader {
	t.Helper()
	r := NewReader(ReaderConfig{
		Brokers:          []string{b.address()},
		Topic:            topic,
		Partition:        partition,
		MinBytes:         1,
		MaxBytes:         1e6,
		MaxWait:          mockTestMaxWait,
		ReadBatchTimeout: 5 * time.Second,
		QueueCapacity:    queueCap,
		ReadBackoffMin:   mockTestBackoff,
		ReadBackoffMax:   mockTestBackoff,
		MaxAttempts:      2,
	})
	t.Cleanup(func() { r.Close() })
	return r
}

func mockMessages(n int, offset int64) []Message {
	msgs := make([]Message, n)
	base := time.Now().Truncate(time.Millisecond)
	for i := range msgs {
		msgs[i] = Message{
			Time:  base.Add(time.Duration(i) * time.Millisecond),
			Value: []byte(strconv.Itoa(int(offset) + i)),
		}
	}
	return msgs
}

// TestReaderMockDeliversAllMessagesInOrder is the baseline: the mock-backed
// reader delivers every produced message exactly once and in offset order.
func TestReaderMockDeliversAllMessagesInOrder(t *testing.T) {
	const topic = "test-topic"
	const partition = 0
	const n = 50

	b := newMockBroker(t)
	defer b.stop()
	b.addPartition(topic, partition)
	b.produce(topic, partition, mockMessages(n, 0)...)

	r := newMockReader(t, b, topic, partition, 10)
	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	for i := 0; i < n; i++ {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			t.Fatalf("FetchMessage %d: %v", i, err)
		}
		if m.Offset != int64(i) {
			t.Fatalf("message %d: got offset %d", i, m.Offset)
		}
		if string(m.Value) != strconv.Itoa(i) {
			t.Fatalf("message %d: got value %q", i, m.Value)
		}
	}
}

// TestReaderMockBoundedPrefetch verifies that the number of unconsumed
// messages never exceeds QueueCapacity: a slow consumer stops the partition
// from buffering more than the configured budget, and fetching resumes once
// the consumer drains messages.
func TestReaderMockBoundedPrefetch(t *testing.T) {
	const topic = "bounded-topic"
	const partition = 0
	const queueCap = 5
	const n = 40

	b := newMockBroker(t)
	defer b.stop()
	b.addPartition(topic, partition)
	b.produce(topic, partition, mockMessages(n, 0)...)

	r := newMockReader(t, b, topic, partition, queueCap)
	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	// A non-group reader starts its partition fetchers lazily on the first
	// FetchMessage call. Consume one message to trigger startup; the fetcher
	// then fills the remaining budget up to the cap.
	first, err := r.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("initial FetchMessage: %v", err)
	}
	if first.Offset != 0 {
		t.Fatalf("first offset = %d, want 0", first.Offset)
	}

	// Wait for the prefetch buffer to fill up to the cap.
	waitUntil(t, func() bool { return r.Stats().QueueLength == queueCap }, 2*time.Second)

	// Give the fetcher time to overshoot if the bound were not enforced.
	time.Sleep(5 * mockTestBackoff)
	if ql := r.Stats().QueueLength; ql != queueCap {
		t.Fatalf("queue length = %d, want exactly %d (bound violated)", ql, queueCap)
	}

	for i := 1; i < n; i++ {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			t.Fatalf("FetchMessage %d: %v", i, err)
		}
		if m.Offset != int64(i) {
			t.Fatalf("message %d: got offset %d", i, m.Offset)
		}
		if ql := r.Stats().QueueLength; ql > queueCap {
			t.Fatalf("after consuming message %d, queue length %d exceeds cap %d", i, ql, queueCap)
		}
	}

	// Budget accounting must stay balanced: tokens held (queue length) plus
	// tokens available always equal the capacity. A leak would make the sum
	// shrink over time; an over-release would make it grow beyond the cap.
	if held := r.Stats().QueueLength; held+int64(len(r.budget)) != int64(queueCap) {
		t.Fatalf("budget unbalanced: held=%d available=%d cap=%d", held, len(r.budget), queueCap)
	}
	if len(r.budget) > queueCap {
		t.Fatalf("available tokens %d exceed cap %d (token over-release)", len(r.budget), queueCap)
	}
}

// TestReaderMockPausedFetchDoesNotBlockReadyMessages verifies the pause
// semantics: while one generation's fetch is paused on the exhausted budget,
// the messages already buffered stay readable, and after Close the reader
// reports io.EOF rather than hanging.
func TestReaderMockPausedFetchDoesNotBlockReadyMessages(t *testing.T) {
	const topic = "pause-topic"
	const partition = 0
	const queueCap = 3

	b := newMockBroker(t)
	defer b.stop()
	b.addPartition(topic, partition)
	b.produce(topic, partition, mockMessages(20, 0)...)

	r := newMockReader(t, b, topic, partition, queueCap)
	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	// Trigger the lazy partition fetcher; it then fills the queue to the cap.
	if _, err := r.FetchMessage(ctx); err != nil {
		t.Fatalf("initial FetchMessage: %v", err)
	}
	waitUntil(t, func() bool { return r.Stats().QueueLength == queueCap }, 2*time.Second)

	// Every buffered message must still be returned promptly even though the
	// fetcher is paused waiting for budget.
	deadline := time.Now().Add(2 * time.Second)
	got := 1 // the first message was already consumed above
	for time.Now().Before(deadline) && got < queueCap {
		mctx, mcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		m, err := r.FetchMessage(mctx)
		mcancel()
		if err != nil {
			t.Fatalf("ready message %d not delivered while fetch is paused: %v", got, err)
		}
		if m.Offset != int64(got) {
			t.Fatalf("got offset %d, want %d", m.Offset, got)
		}
		got++
	}
	if got != queueCap {
		t.Fatalf("only %d of %d ready messages were delivered", got, queueCap)
	}

	// Closing while the partition's next fetch is paused must return promptly.
	closed := make(chan struct{})
	go func() {
		r.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung while a fetch was paused on the budget")
	}

	// Any messages still buffered at Close time are delivered first (matching
	// the pre-existing Reader semantics); the stream then ends with io.EOF.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	for {
		if _, err := r.FetchMessage(drainCtx); errors.Is(err, io.EOF) {
			return
		} else if err != nil {
			t.Fatalf("after Close, unexpected error: %v", err)
		}
	}
}

// TestReaderMockPartitionErrorIsolation verifies that a fetch error on one
// partition is surfaced but does not prevent another partition from
// delivering its messages. In a consumer group the same Reader can hold many
// partition readers; here we drive start() with two partitions directly.
func TestReaderMockPartitionErrorIsolation(t *testing.T) {
	const topic = "isolation-topic"
	const goodPartition = 0
	const badPartition = 1
	const queueCap = 10

	b := newMockBroker(t)
	defer b.stop()
	b.addPartition(topic, goodPartition)
	b.addPartition(topic, badPartition)
	b.produce(topic, goodPartition, mockMessages(20, 0)...)
	// A generic kafka error is surfaced through sendError (unlike leader
	// changes, which the reader retries internally).
	b.failFetch(topic, badPartition, Unknown)

	r := newMockReader(t, b, topic, goodPartition, queueCap)

	// Emulate a consumer-group assignment with two partitions.
	r.subscribe(map[string][]PartitionAssignment{
		topic: {
			{ID: goodPartition, Offset: FirstOffset},
			{ID: badPartition, Offset: FirstOffset},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	// The good partition's messages must all come through despite the bad
	// partition continuously failing and retrying with backoff. Errors and
	// messages are multiplexed on the same queue, so collect both.
	goodOffsets := map[int64]bool{}
	sawBadPartitionError := false
	deadline := time.Now().Add(3 * time.Second)
	for (len(goodOffsets) < 20 || !sawBadPartitionError) && time.Now().Before(deadline) {
		mctx, mcancel := context.WithTimeout(ctx, 500*time.Millisecond)
		m, err := r.FetchMessage(mctx)
		mcancel()
		if err != nil {
			if errors.Is(err, Unknown) {
				sawBadPartitionError = true
				continue
			}
			t.Fatalf("unexpected error: %v", err)
		}
		if m.Partition != goodPartition {
			t.Fatalf("received message from partition %d, want %d", m.Partition, goodPartition)
		}
		if goodOffsets[m.Offset] {
			t.Fatalf("duplicate delivery of offset %d", m.Offset)
		}
		goodOffsets[m.Offset] = true
	}
	if len(goodOffsets) != 20 {
		t.Fatalf("good partition delivered %d/20 messages while another partition was failing", len(goodOffsets))
	}
	if !sawBadPartitionError {
		t.Fatal("the failing partition's error was never surfaced")
	}

	// The bad partition only ever emitted error placeholders, so it must not
	// have consumed any prefetch tokens: the budget stays balanced.
	if got := len(r.budget); got > queueCap {
		t.Fatalf("budget has %d tokens, more than cap %d (error path leaked accounting)", got, queueCap)
	}
}

// TestReaderMockSharedBudgetAcrossPartitions verifies the prefetch cap is a
// global limit shared by every partition, not a per-partition allowance. With
// two active partitions and a small budget, the combined in-flight count must
// never exceed QueueCapacity.
func TestReaderMockSharedBudgetAcrossPartitions(t *testing.T) {
	const topic = "shared-topic"
	const queueCap = 4
	const partitions = 3
	const perPartition = 30

	b := newMockBroker(t)
	defer b.stop()
	for p := 0; p < partitions; p++ {
		b.addPartition(topic, p)
		b.produce(topic, p, mockMessages(perPartition, 0)...)
	}

	r := newMockReader(t, b, topic, 0, queueCap)
	assignments := map[string][]PartitionAssignment{topic: {}}
	for p := 0; p < partitions; p++ {
		assignments[topic] = append(assignments[topic], PartitionAssignment{ID: p, Offset: FirstOffset})
	}
	r.subscribe(assignments)

	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	// Trigger fetching and let the partitions fill the shared budget.
	warmupMessage, err := r.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("initial FetchMessage: %v", err)
	}
	waitUntil(t, func() bool { return r.Stats().QueueLength == queueCap }, 2*time.Second)
	time.Sleep(5 * mockTestBackoff)
	if ql := r.Stats().QueueLength; ql > queueCap {
		t.Fatalf("combined in-flight messages %d exceed shared cap %d", ql, queueCap)
	}

	// Consume everything; ordering per partition stays strictly increasing.
	nextOffset := make(map[int]int64, partitions)
	total := partitions * perPartition

	// The first FetchMessage above both triggered the lazy fetchers and
	// consumed one message; account for it before draining the rest.
	firstConsumed := false
	consumed := 0
	for consumed < total {
		var m Message
		if !firstConsumed {
			// Reuse the message already fetched during budget warm-up.
			m = warmupMessage
			firstConsumed = true
		} else {
			var err error
			m, err = r.FetchMessage(ctx)
			if err != nil {
				t.Fatalf("FetchMessage %d: %v", consumed, err)
			}
		}
		if m.Offset != nextOffset[m.Partition] {
			t.Fatalf("partition %d: got offset %d, want %d (ordering broken)",
				m.Partition, m.Offset, nextOffset[m.Partition])
		}
		nextOffset[m.Partition] = m.Offset + 1
		consumed++
		if ql := r.Stats().QueueLength; ql > queueCap {
			t.Fatalf("after consume %d, queue length %d exceeds cap %d", consumed, ql, queueCap)
		}
	}

	// Every partition's full log must have been delivered in order.
	for p := 0; p < partitions; p++ {
		if nextOffset[p] != int64(perPartition) {
			t.Fatalf("partition %d consumed %d messages, want %d", p, nextOffset[p], perPartition)
		}
	}
}

// TestReaderMockFailingPartitionRecovers verifies a partition that fails and
// is retried with backoff resumes delivering messages once it recovers,
// without ever blocking the other partition.
func TestReaderMockFailingPartitionRecovers(t *testing.T) {
	const topic = "recover-topic"
	const goodPartition = 0
	const flakyPartition = 1
	const queueCap = 8

	b := newMockBroker(t)
	defer b.stop()
	b.addPartition(topic, goodPartition)
	b.addPartition(topic, flakyPartition)
	b.produce(topic, goodPartition, mockMessages(10, 0)...)
	b.produce(topic, flakyPartition, mockMessages(10, 0)...)
	b.failFetch(topic, flakyPartition, Unknown)

	r := newMockReader(t, b, topic, goodPartition, queueCap)
	r.subscribe(map[string][]PartitionAssignment{
		topic: {
			{ID: goodPartition, Offset: FirstOffset},
			{ID: flakyPartition, Offset: FirstOffset},
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	goodSeen := map[int64]bool{}
	sawError := false
	deadline := time.Now().Add(3 * time.Second)
	// Keep pulling until both conditions hold: good-partition messages flow
	// and the flaky partition's error has been observed at least once.
	for (len(goodSeen) < 10 || !sawError) && time.Now().Before(deadline) {
		mctx, mc := context.WithTimeout(ctx, 500*time.Millisecond)
		m, err := r.FetchMessage(mctx)
		mc()
		if err != nil {
			switch {
			case errors.Is(err, Unknown):
				sawError = true
			case errors.Is(err, context.DeadlineExceeded):
				// The good partition is drained and the flaky one is backing
				// off; keep polling until its next error surfaces.
			default:
				t.Fatalf("unexpected error: %v", err)
			}
			continue
		}
		if m.Partition == goodPartition {
			goodSeen[m.Offset] = true
		}
	}
	if len(goodSeen) != 10 {
		t.Fatalf("good partition delivered %d/10 messages during flaky failures", len(goodSeen))
	}
	if !sawError {
		t.Fatal("expected the flaky partition's error before recovery")
	}

	// Recover the flaky partition; its messages must now flow through.
	b.mu.Lock()
	delete(b.failPartitions, topicPartition{topic: topic, partition: int32(flakyPartition)})
	b.mu.Unlock()

	flakySeen := map[int64]bool{}
	deadline = time.Now().Add(3 * time.Second)
	for len(flakySeen) < 10 && time.Now().Before(deadline) {
		mctx, mc := context.WithTimeout(ctx, 500*time.Millisecond)
		m, err := r.FetchMessage(mctx)
		mc()
		if err != nil {
			switch {
			case errors.Is(err, Unknown), errors.Is(err, context.DeadlineExceeded):
				continue // a retry still in flight / backoff window
			default:
				t.Fatalf("unexpected error after recovery: %v", err)
			}
		}
		if m.Partition == flakyPartition {
			if flakySeen[m.Offset] {
				t.Fatalf("duplicate offset %d after recovery", m.Offset)
			}
			flakySeen[m.Offset] = true
		}
	}
	if len(flakySeen) != 10 {
		t.Fatalf("recovered partition delivered %d/10 messages", len(flakySeen))
	}
}

// TestReaderMockNoFetchAfterClose verifies that once Close has returned, the
// reader does not start new fetch requests against the broker.
func TestReaderMockNoFetchAfterClose(t *testing.T) {
	const topic = "closed-topic"
	const partition = 0
	const queueCap = 2

	b := newMockBroker(t)
	defer b.stop()
	b.fetchCh = make(chan mockFetchEvent, 256)
	b.addPartition(topic, partition)
	b.produce(topic, partition, mockMessages(30, 0)...)

	r := newMockReader(t, b, topic, partition, queueCap)
	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()

	// Trigger the lazy fetcher and wait until the queue fills to the cap so a
	// fetch is known to be in progress/paused before closing.
	if _, err := r.FetchMessage(ctx); err != nil {
		t.Fatalf("initial FetchMessage: %v", err)
	}
	waitUntil(t, func() bool { return r.Stats().QueueLength == queueCap }, 2*time.Second)

	// Drain in-flight fetch events, then close and ensure nothing new arrives.
drain:
	for {
		select {
		case <-b.fetchCh:
		default:
			break drain
		}
	}

	r.Close()
	// The backoff window is much shorter than this sleep, so a leaked fetch
	// loop would have shown up.
	time.Sleep(10 * mockTestBackoff)
	select {
	case ev := <-b.fetchCh:
		t.Fatalf("fetch started after Close: %+v", ev)
	default:
	}

	// Messages already buffered before Close are still delivered (the
	// pre-existing Reader semantics); once drained, FetchMessage reports EOF.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	for {
		_, err := r.FetchMessage(drainCtx)
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("draining after Close returned unexpected error: %v", err)
		}
	}
}

func waitUntil(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}
