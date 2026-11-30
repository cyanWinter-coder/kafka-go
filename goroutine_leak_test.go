package kafka

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestReaderMockGoroutineCleanup(t *testing.T) {
	b := newMockBroker(t)
	defer b.stop()
	const topic = "leak-topic"
	const partitions = 4
	for p := 0; p < partitions; p++ {
		b.addPartition(topic, p)
		b.produce(topic, p, mockMessages(20, 0)...)
	}

	// Warm up other background goroutines so the baseline is stable.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	r := NewReader(ReaderConfig{
		Brokers:          []string{b.address()},
		Topic:            topic,
		Partition:        0,
		MinBytes:         1,
		MaxBytes:         1e6,
		MaxWait:          mockTestMaxWait,
		ReadBatchTimeout: 5 * time.Second,
		QueueCapacity:    6,
		ReadBackoffMin:   mockTestBackoff,
		ReadBackoffMax:   mockTestBackoff,
		MaxAttempts:      2,
	})
	assignments := map[string][]PartitionAssignment{topic: {}}
	for p := 0; p < partitions; p++ {
		assignments[topic] = append(assignments[topic], PartitionAssignment{ID: p, Offset: FirstOffset})
	}
	r.subscribe(assignments)

	ctx, cancel := context.WithTimeout(context.Background(), mockTestTimeout)
	defer cancel()
	// Exercise the fetchers.
	for i := 0; i < 10; i++ {
		if _, err := r.FetchMessage(ctx); err != nil {
			t.Fatalf("FetchMessage %d: %v", i, err)
		}
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Allow the fetcher/forwarder goroutines and the broker-side handlers to
	// wind down.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseline {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: baseline=%d after Close=%d", baseline, runtime.NumGoroutine())
}
