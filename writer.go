package kafka

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	metadataAPI "github.com/segmentio/kafka-go/protocol/metadata"
)

// The Writer type provides the implementation of a producer of kafka messages
// that automatically distributes messages across partitions of a single topic
// using a configurable balancing policy.
//
// Writes manage the dispatch of messages across partitions of the topic they
// are configured to write to using a Balancer, and aggregate batches to
// optimize the writes to kafka.
//
// Writers may be configured to be used synchronously or asynchronously. When
// use synchronously, calls to WriteMessages block until the messages have been
// written to kafka. In this mode, the program should inspect the error returned
// by the function and test if it an instance of kafka.WriteErrors in order to
// identify which messages have succeeded or failed, for example:
//
//		// Construct a synchronous writer (the default mode).
//		w := &kafka.Writer{
//			Addr:         kafka.TCP("localhost:9092", "localhost:9093", "localhost:9094"),
//			Topic:        "topic-A",
//			RequiredAcks: kafka.RequireAll,
//		}
//
//		...
//
//	 // Passing a context can prevent the operation from blocking indefinitely.
//		switch err := w.WriteMessages(ctx, msgs...).(type) {
//		case nil:
//		case kafka.WriteErrors:
//			for i := range msgs {
//				if err[i] != nil {
//					// handle the error writing msgs[i]
//					...
//				}
//			}
//		default:
//			// handle other errors
//			...
//		}
//
// In asynchronous mode, the program may configure a completion handler on the
// writer to receive notifications of messages being written to kafka:
//
//	w := &kafka.Writer{
//		Addr:         kafka.TCP("localhost:9092", "localhost:9093", "localhost:9094"),
//		Topic:        "topic-A",
//		RequiredAcks: kafka.RequireAll,
//		Async:        true, // make the writer asynchronous
//		Completion: func(messages []kafka.Message, err error) {
//			...
//		},
//	}
//
//	...
//
//	// Because the writer is asynchronous, there is no need for the context to
//	// be cancelled, the call will never block.
//	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
//		// Only validation errors would be reported in this case.
//		...
//	}
//
// Methods of Writer are safe to use concurrently from multiple goroutines,
// however the writer configuration should not be modified after first use.
type Writer struct {
	// Address of the kafka cluster that this writer is configured to send
	// messages to.
	//
	// This field is required, attempting to write messages to a writer with a
	// nil address will error.
	Addr net.Addr

	// Topic is the name of the topic that the writer will produce messages to.
	//
	// Setting this field or not is a mutually exclusive option. If you set Topic
	// here, you must not set Topic for any produced Message. Otherwise, if you	do
	// not set Topic, every Message must have Topic specified.
	Topic string

	// The balancer used to distribute messages across partitions.
	//
	// The default is to use a round-robin distribution.
	Balancer Balancer

	// Limit on how many attempts will be made to deliver a message.
	//
	// The default is to try at most 10 times.
	MaxAttempts int

	// WriteBackoffMin optionally sets the smallest amount of time the writer waits before
	// it attempts to write a batch of messages
	//
	// Default: 100ms
	WriteBackoffMin time.Duration

	// WriteBackoffMax optionally sets the maximum amount of time the writer waits before
	// it attempts to write a batch of messages
	//
	// Default: 1s
	WriteBackoffMax time.Duration

	// Limit on how many messages will be buffered before being sent to a
	// partition.
	//
	// The default is to use a target batch size of 100 messages.
	BatchSize int

	// Limit the maximum size of a request in bytes before being sent to
	// a partition.
	//
	// The default is to use a kafka default value of 1048576.
	BatchBytes int64

	// Time limit on how often incomplete message batches will be flushed to
	// kafka.
	//
	// The default is to flush at least every second.
	BatchTimeout time.Duration

	// Timeout for read operations performed by the Writer.
	//
	// Defaults to 10 seconds.
	ReadTimeout time.Duration

	// Timeout for write operation performed by the Writer.
	//
	// Defaults to 10 seconds.
	WriteTimeout time.Duration

	// Number of acknowledges from partition replicas required before receiving
	// a response to a produce request, the following values are supported:
	//
	//  RequireNone (0)  fire-and-forget, do not wait for acknowledgements from the
	//  RequireOne  (1)  wait for the leader to acknowledge the writes
	//  RequireAll  (-1) wait for the full ISR to acknowledge the writes
	//
	// Defaults to RequireNone.
	RequiredAcks RequiredAcks

	// Setting this flag to true causes the WriteMessages method to never block.
	// It also means that errors are ignored since the caller will not receive
	// the returned value. Use this only if you don't care about guarantees of
	// whether the messages were written to kafka.
	//
	// Defaults to false.
	Async bool

	// An optional function called when the writer succeeds or fails the
	// delivery of messages to a kafka partition. When writing the messages
	// fails, the `err` parameter will be non-nil.
	//
	// The messages that the Completion function is called with have their
	// topic, partition, offset, and time set based on the Produce responses
	// received from kafka. All messages passed to a call to the function have
	// been written to the same partition. The keys and values of messages are
	// referencing the original byte slices carried by messages in the calls to
	// WriteMessages.
	//
	// The function is called from goroutines started by the writer. Calls to
	// Close will block on the Completion function calls. When the Writer is
	// not writing asynchronously, the WriteMessages call will also block on
	// Completion function, which is a useful guarantee if the byte slices
	// for the message keys and values are intended to be reused after the
	// WriteMessages call returned.
	//
	// If a completion function panics, the program terminates because the
	// panic is not recovered by the writer and bubbles up to the top of the
	// goroutine's call stack.
	Completion func(messages []Message, err error)

	// Compression set the compression codec to be used to compress messages.
	Compression Compression

	// If not nil, specifies a logger used to report internal changes within the
	// writer.
	Logger Logger

	// ErrorLogger is the logger used to report errors. If nil, the writer falls
	// back to using Logger instead.
	ErrorLogger Logger

	// A transport used to send messages to kafka clusters.
	//
	// If nil, DefaultTransport is used.
	Transport RoundTripper

	// AllowAutoTopicCreation notifies writer to create topic if missing.
	AllowAutoTopicCreation bool

	// EnableIdempotence makes the writer use the Kafka idempotent producer
	// protocol. Each record batch is sent with a producer id, epoch and base
	// sequence, and a batch that must be retried is sent again with the exact
	// same identity and sequence numbers. The broker then discards a batch it
	// has already appended, so a retry after a lost acknowledgement cannot
	// create duplicates.
	//
	// Idempotent delivery requires the v2 record format (Kafka 0.11 or
	// later) and an acknowledgement level of RequireAll or RequireOne. When
	// this field is enabled with RequireNone, WriteMessages fails before
	// producing anything. If the producer identity cannot be (re)established
	// or a batch can no longer be retried safely, the batch fails with a
	// deterministic error and the epoch is advanced before any later batch is
	// written, so the broker never sees a sequence gap attributed to the old
	// epoch.
	//
	// Defaults to false, in which case the writer behaves exactly as before.
	EnableIdempotence bool

	// Manages the current set of partition-topic writers.
	group   sync.WaitGroup
	mutex   sync.Mutex
	closed  bool
	writers map[topicPartition]*partitionWriter

	// idempotent tracks the producer identity shared by all partitions of
	// this writer. It is only used when EnableIdempotence is set.
	idempotent writerIdempotence

	// writer stats are all made of atomic values, no need for synchronization.
	// Use a pointer to ensure 64-bit alignment of the values. The once value is
	// used to lazily create the value when first used, allowing programs to use
	// the zero-value value of Writer.
	once sync.Once
	*writerStats

	// If no balancer is configured, the writer uses this one. RoundRobin values
	// are safe to use concurrently from multiple goroutines, there is no need
	// for extra synchronization to access this field.
	roundRobin RoundRobin

	// non-nil when a transport was created by NewWriter, remove in 1.0.
	transport *Transport
}

// WriterConfig is a configuration type used to create new instances of Writer.
//
// DEPRECATED: writer values should be configured directly by assigning their
// exported fields. This type is kept for backward compatibility, and will be
// removed in version 1.0.
type WriterConfig struct {
	// The list of brokers used to discover the partitions available on the
	// kafka cluster.
	//
	// This field is required, attempting to create a writer with an empty list
	// of brokers will panic.
	Brokers []string

	// The topic that the writer will produce messages to.
	//
	// If provided, this will be used to set the topic for all produced messages.
	// If not provided, each Message must specify a topic for itself. This must be
	// mutually exclusive, otherwise the Writer will return an error.
	Topic string

	// The dialer used by the writer to establish connections to the kafka
	// cluster.
	//
	// If nil, the default dialer is used instead.
	Dialer *Dialer

	// The balancer used to distribute messages across partitions.
	//
	// The default is to use a round-robin distribution.
	Balancer Balancer

	// Limit on how many attempts will be made to deliver a message.
	//
	// The default is to try at most 10 times.
	MaxAttempts int

	// DEPRECATED: in versions prior to 0.4, the writer used channels internally
	// to dispatch messages to partitions. This has been replaced by an in-memory
	// aggregation of batches which uses shared state instead of message passing,
	// making this option unnecessary.
	QueueCapacity int

	// Limit on how many messages will be buffered before being sent to a
	// partition.
	//
	// The default is to use a target batch size of 100 messages.
	BatchSize int

	// Limit the maximum size of a request in bytes before being sent to
	// a partition.
	//
	// The default is to use a kafka default value of 1048576.
	BatchBytes int

	// Time limit on how often incomplete message batches will be flushed to
	// kafka.
	//
	// The default is to flush at least every second.
	BatchTimeout time.Duration

	// Timeout for read operations performed by the Writer.
	//
	// Defaults to 10 seconds.
	ReadTimeout time.Duration

	// Timeout for write operation performed by the Writer.
	//
	// Defaults to 10 seconds.
	WriteTimeout time.Duration

	// DEPRECATED: in versions prior to 0.4, the writer used to maintain a cache
	// the topic layout. With the change to use a transport to manage connections,
	// the responsibility of syncing the cluster layout has been delegated to the
	// transport.
	RebalanceInterval time.Duration

	// DEPRECATED: in versions prior to 0.4, the writer used to manage connections
	// to the kafka cluster directly. With the change to use a transport to manage
	// connections, the writer has no connections to manage directly anymore.
	IdleConnTimeout time.Duration

	// Number of acknowledges from partition replicas required before receiving
	// a response to a produce request. The default is -1, which means to wait for
	// all replicas, and a value above 0 is required to indicate how many replicas
	// should acknowledge a message to be considered successful.
	RequiredAcks int

	// Setting this flag to true causes the WriteMessages method to never block.
	// It also means that errors are ignored since the caller will not receive
	// the returned value. Use this only if you don't care about guarantees of
	// whether the messages were written to kafka.
	Async bool

	// CompressionCodec set the codec to be used to compress Kafka messages.
	CompressionCodec

	// If not nil, specifies a logger used to report internal changes within the
	// writer.
	Logger Logger

	// ErrorLogger is the logger used to report errors. If nil, the writer falls
	// back to using Logger instead.
	ErrorLogger Logger
}

type topicPartition struct {
	topic     string
	partition int32
}

// Validate method validates WriterConfig properties.
func (config *WriterConfig) Validate() error {
	if len(config.Brokers) == 0 {
		return errors.New("cannot create a kafka writer with an empty list of brokers")
	}
	return nil
}

// WriterStats is a data structure returned by a call to Writer.Stats that
// exposes details about the behavior of the writer.
type WriterStats struct {
	Writes   int64 `metric:"kafka.writer.write.count"     type:"counter"`
	Messages int64 `metric:"kafka.writer.message.count"   type:"counter"`
	Bytes    int64 `metric:"kafka.writer.message.bytes"   type:"counter"`
	Errors   int64 `metric:"kafka.writer.error.count"     type:"counter"`

	BatchTime      DurationStats `metric:"kafka.writer.batch.seconds"`
	BatchQueueTime DurationStats `metric:"kafka.writer.batch.queue.seconds"`
	WriteTime      DurationStats `metric:"kafka.writer.write.seconds"`
	WaitTime       DurationStats `metric:"kafka.writer.wait.seconds"`
	Retries        int64         `metric:"kafka.writer.retries.count" type:"counter"`
	BatchSize      SummaryStats  `metric:"kafka.writer.batch.size"`
	BatchBytes     SummaryStats  `metric:"kafka.writer.batch.bytes"`

	MaxAttempts     int64         `metric:"kafka.writer.attempts.max"  type:"gauge"`
	WriteBackoffMin time.Duration `metric:"kafka.writer.backoff.min"   type:"gauge"`
	WriteBackoffMax time.Duration `metric:"kafka.writer.backoff.max"   type:"gauge"`
	MaxBatchSize    int64         `metric:"kafka.writer.batch.max"     type:"gauge"`
	BatchTimeout    time.Duration `metric:"kafka.writer.batch.timeout" type:"gauge"`
	ReadTimeout     time.Duration `metric:"kafka.writer.read.timeout"  type:"gauge"`
	WriteTimeout    time.Duration `metric:"kafka.writer.write.timeout" type:"gauge"`
	RequiredAcks    int64         `metric:"kafka.writer.acks.required" type:"gauge"`
	Async           bool          `metric:"kafka.writer.async"         type:"gauge"`

	Topic string `tag:"topic"`

	// DEPRECATED: these fields will only be reported for backward compatibility
	// if the Writer was constructed with NewWriter.
	Dials    int64         `metric:"kafka.writer.dial.count" type:"counter"`
	DialTime DurationStats `metric:"kafka.writer.dial.seconds"`

	// DEPRECATED: these fields were meaningful prior to kafka-go 0.4, changes
	// to the internal implementation and the introduction of the transport type
	// made them unnecessary.
	//
	// The values will be zero but are left for backward compatibility to avoid
	// breaking programs that used these fields.
	Rebalances        int64
	RebalanceInterval time.Duration
	QueueLength       int64
	QueueCapacity     int64
	ClientID          string
}

// writerStats is a struct that contains statistics on a writer.
//
// Since atomic is used to mutate the statistics the values must be 64-bit aligned.
// This is easily accomplished by always allocating this struct directly, (i.e. using a pointer to the struct).
// See https://golang.org/pkg/sync/atomic/#pkg-note-BUG
type writerStats struct {
	dials          counter
	writes         counter
	messages       counter
	bytes          counter
	errors         counter
	dialTime       summary
	batchTime      summary
	batchQueueTime summary
	writeTime      summary
	waitTime       summary
	retries        counter
	batchSize      summary
	batchSizeBytes summary
}

// NewWriter creates and returns a new Writer configured with config.
//
// DEPRECATED: Writer value can be instantiated and configured directly,
// this function is retained for backward compatibility and will be removed
// in version 1.0.
func NewWriter(config WriterConfig) *Writer {
	if err := config.Validate(); err != nil {
		panic(err)
	}

	if config.Dialer == nil {
		config.Dialer = DefaultDialer
	}

	if config.Balancer == nil {
		config.Balancer = &RoundRobin{}
	}

	// Converts the pre-0.4 Dialer API into a Transport.
	kafkaDialer := DefaultDialer
	if config.Dialer != nil {
		kafkaDialer = config.Dialer
	}

	dialer := (&net.Dialer{
		Timeout:       kafkaDialer.Timeout,
		Deadline:      kafkaDialer.Deadline,
		LocalAddr:     kafkaDialer.LocalAddr,
		DualStack:     kafkaDialer.DualStack,
		FallbackDelay: kafkaDialer.FallbackDelay,
		KeepAlive:     kafkaDialer.KeepAlive,
	})

	var resolver Resolver
	if r, ok := kafkaDialer.Resolver.(*net.Resolver); ok {
		dialer.Resolver = r
	} else {
		resolver = kafkaDialer.Resolver
	}

	stats := new(writerStats)
	// For backward compatibility with the pre-0.4 APIs, support custom
	// resolvers by wrapping the dial function.
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		start := time.Now()
		defer func() {
			stats.dials.observe(1)
			stats.dialTime.observe(int64(time.Since(start)))
		}()
		address, err := lookupHost(ctx, addr, resolver)
		if err != nil {
			return nil, err
		}
		return dialer.DialContext(ctx, network, address)
	}

	idleTimeout := config.IdleConnTimeout
	if idleTimeout == 0 {
		// Historical default value of WriterConfig.IdleTimeout, 9 minutes seems
		// like it is way too long when there is no ping mechanism in the kafka
		// protocol.
		idleTimeout = 9 * time.Minute
	}

	metadataTTL := config.RebalanceInterval
	if metadataTTL == 0 {
		// Historical default value of WriterConfig.RebalanceInterval.
		metadataTTL = 15 * time.Second
	}

	transport := &Transport{
		Dial:        dial,
		SASL:        kafkaDialer.SASLMechanism,
		TLS:         kafkaDialer.TLS,
		ClientID:    kafkaDialer.ClientID,
		IdleTimeout: idleTimeout,
		MetadataTTL: metadataTTL,
	}

	w := &Writer{
		Addr:         TCP(config.Brokers...),
		Topic:        config.Topic,
		MaxAttempts:  config.MaxAttempts,
		BatchSize:    config.BatchSize,
		Balancer:     config.Balancer,
		BatchBytes:   int64(config.BatchBytes),
		BatchTimeout: config.BatchTimeout,
		ReadTimeout:  config.ReadTimeout,
		WriteTimeout: config.WriteTimeout,
		RequiredAcks: RequiredAcks(config.RequiredAcks),
		Async:        config.Async,
		Logger:       config.Logger,
		ErrorLogger:  config.ErrorLogger,
		Transport:    transport,
		transport:    transport,
		writerStats:  stats,
	}

	if config.RequiredAcks == 0 {
		// Historically the writers created by NewWriter have used "all" as the
		// default value when 0 was specified.
		w.RequiredAcks = RequireAll
	}

	if config.CompressionCodec != nil {
		w.Compression = Compression(config.CompressionCodec.Code())
	}

	return w
}

// enter is called by WriteMessages to indicate that a new inflight operation
// has started, which helps synchronize with Close and ensure that the method
// does not return until all inflight operations were completed.
func (w *Writer) enter() bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if w.closed {
		return false
	}
	w.group.Add(1)
	return true
}

// leave is called by WriteMessages to indicate that the inflight operation has
// completed.
func (w *Writer) leave() { w.group.Done() }

// spawn starts a new asynchronous operation on the writer. This method is used
// instead of starting goroutines inline to help manage the state of the
// writer's wait group. The wait group is used to block Close calls until all
// inflight operations have completed, therefore automatically including those
// started with calls to spawn.
func (w *Writer) spawn(f func()) {
	w.group.Add(1)
	go func() {
		defer w.group.Done()
		f()
	}()
}

// Close flushes pending writes, and waits for all writes to complete before
// returning. Calling Close also prevents new writes from being submitted to
// the writer, further calls to WriteMessages and the like will fail with
// io.ErrClosedPipe.
//
// Every record that was queued before Close is completed exactly once: it is
// either produced, or its batch fails with a deterministic error. Callers
// waiting in WriteMessages and the Completion handler each observe at most one
// result per batch.
func (w *Writer) Close() error {
	w.mutex.Lock()
	// Marking the writer as closed here causes future calls to WriteMessages to
	// fail with io.ErrClosedPipe. Mutation of this field is synchronized on the
	// writer's mutex to ensure that no more increments of the wait group are
	// performed afterwards (which could otherwise race with the Wait below).
	w.closed = true

	// close all writers to trigger any pending batches
	for _, writer := range w.writers {
		writer.close()
	}

	// Keep the writers until all batches are accounted for; they are removed
	// after the wait below so failUnstartedBatches can still see them.
	stopped := make([]*partitionWriter, 0, len(w.writers))
	for _, writer := range w.writers {
		stopped = append(stopped, writer)
	}
	for partition := range w.writers {
		delete(w.writers, partition)
	}

	w.mutex.Unlock()
	w.group.Wait()

	// Any batch that was never picked up by a partition writer goroutine (for
	// example because the queue was closed before it could be written) is
	// failed here so its caller and Completion handler observe a result.
	for _, writer := range stopped {
		for _, batch := range writer.outstanding() {
			w.finalizeBatch(batch, errWriterClosed)
		}
	}

	if w.transport != nil {
		w.transport.CloseIdleConnections()
	}

	return nil
}

// Flush waits until all messages buffered at the time of the call have been
// written, or until the context is canceled. Unlike Close it does not prevent
// later writes; messages added after the call may or may not be included.
//
// If the context is canceled before a queued batch was picked up for writing,
// Flush fails that batch with the context's error so the caller and the
// Completion handler observe a deterministic result instead of the records
// being written after Flush returned. A batch already being produced may still
// reach kafka; when the context is canceled while waiting on it, Flush returns
// the context error and leaves that batch alone.
func (w *Writer) Flush(ctx context.Context) error {
	w.mutex.Lock()
	writers := make([]*partitionWriter, 0, len(w.writers))
	for _, writer := range w.writers {
		writers = append(writers, writer)
	}
	w.mutex.Unlock()

	for _, writer := range writers {
		writer.flushCurrent()
	}

	var pending []*writeBatch
	for _, writer := range writers {
		pending = append(pending, writer.outstanding()...)
	}

	for _, batch := range pending {
		select {
		case <-batch.done:
		case <-ctx.Done():
			// Fail whatever is still waiting in the queue; a batch that is
			// already being produced is left to finish on its own.
			for _, writer := range writers {
				for _, queued := range writer.failQueued(ctx.Err()) {
					_ = queued
				}
			}
			return ctx.Err()
		}
	}
	return nil
}

// WriteMessages writes a batch of messages to the kafka topic configured on this
// writer.
//
// Unless the writer was configured to write messages asynchronously, the method
// blocks until all messages have been written, or until the maximum number of
// attempts was reached.
//
// When sending synchronously and the writer's batch size is configured to be
// greater than 1, this method blocks until either a full batch can be assembled
// or the batch timeout is reached.  The batch size and timeouts are evaluated
// per partition, so the choice of Balancer can also influence the flushing
// behavior.  For example, the Hash balancer will require on average N * batch
// size messages to trigger a flush where N is the number of partitions.  The
// best way to achieve good batching behavior is to share one Writer amongst
// multiple go routines.
//
// When the method returns an error, it may be of type kafka.WriteError to allow
// the caller to determine the status of each message.
//
// The context passed as first argument may also be used to asynchronously
// cancel the operation. Note that in this case there are no guarantees made on
// whether messages were written to kafka, they might also still be written
// after this method has already returned, therefore it is important to not
// modify byte slices of passed messages if WriteMessages returned early due
// to a canceled context.
// The program should assume that the whole batch failed and re-write the
// messages later (which could then cause duplicates).
func (w *Writer) WriteMessages(ctx context.Context, msgs ...Message) error {
	if w.Addr == nil {
		return errors.New("kafka.(*Writer).WriteMessages: cannot create a kafka writer with a nil address")
	}

	if !w.enter() {
		return io.ErrClosedPipe
	}
	defer w.leave()

	if len(msgs) == 0 {
		return nil
	}

	if w.EnableIdempotence {
		// Idempotent delivery is only meaningful when the broker acks the
		// write; with RequireNone the writer cannot learn whether a batch was
		// appended, so it can neither retry it safely nor report a
		// deterministic result. Refuse the configuration instead of silently
		// falling back to a non-idempotent delivery.
		if w.RequiredAcks == RequireNone {
			return errors.New("kafka.(*Writer).WriteMessages: idempotent delivery requires RequiredAcks to be RequireAll or RequireOne")
		}

		// Establish the producer identity before the first batch is
		// enqueued, so every batch of this call carries the same epoch.
		if _, err := w.producerIdentity(ctx); err != nil {
			return err
		}
	}

	balancer := w.balancer()
	batchBytes := w.batchBytes()

	for i := range msgs {
		n := int64(msgs[i].totalSize())
		if n > batchBytes {
			// This error is left for backward compatibility with historical
			// behavior, but it can yield O(N^2) behaviors. The expectations
			// are that the program will check if WriteMessages returned a
			// MessageTooLargeError, discard the message that was exceeding
			// the maximum size, and try again.
			return messageTooLarge(msgs, i)
		}
	}

	// We use int32 here to halve the memory footprint (compared to using int
	// on 64 bits architectures). We map lists of the message indexes instead
	// of the message values for the same reason, int32 is 4 bytes, vs a full
	// Message value which is 100+ bytes and contains pointers and contributes
	// to increasing GC work.
	assignments := make(map[topicPartition][]int32)

	for i, msg := range msgs {
		topic, err := w.chooseTopic(msg)
		if err != nil {
			return err
		}

		numPartitions, err := w.partitions(ctx, topic)
		if err != nil {
			return err
		}

		partition := balancer.Balance(msg, loadCachedPartitions(numPartitions)...)

		key := topicPartition{
			topic:     topic,
			partition: int32(partition),
		}

		assignments[key] = append(assignments[key], int32(i))
	}

	batches := w.batchMessages(msgs, assignments)
	if w.Async {
		return nil
	}

	done := ctx.Done()
	hasErrors := false
	for batch := range batches {
		select {
		case <-done:
			return ctx.Err()
		case <-batch.done:
			if batch.err != nil {
				hasErrors = true
			}
		}
	}

	if !hasErrors {
		return nil
	}

	werr := make(WriteErrors, len(msgs))

	for batch, indexes := range batches {
		for _, i := range indexes {
			werr[i] = batch.err
		}
	}
	return werr
}

func (w *Writer) batchMessages(messages []Message, assignments map[topicPartition][]int32) map[*writeBatch][]int32 {
	var batches map[*writeBatch][]int32
	if !w.Async {
		batches = make(map[*writeBatch][]int32, len(assignments))
	}

	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.writers == nil {
		w.writers = map[topicPartition]*partitionWriter{}
	}

	for key, indexes := range assignments {
		writer := w.writers[key]
		if writer == nil {
			writer = newPartitionWriter(w, key)
			w.writers[key] = writer
		}
		wbatches := writer.writeMessages(messages, indexes)

		for batch, idxs := range wbatches {
			batches[batch] = idxs
		}
	}

	return batches
}

func (w *Writer) produce(key topicPartition, batch *writeBatch, producer *BatchProducer) (*ProduceResponse, error) {
	timeout := w.writeTimeout()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	return w.client(timeout).Produce(ctx, &ProduceRequest{
		Partition:    int(key.partition),
		Topic:        key.topic,
		RequiredAcks: w.RequiredAcks,
		Compression:  w.Compression,
		Records: &writerRecords{
			msgs: batch.msgs,
		},
		Producer: producer,
	})
}

func (w *Writer) partitions(ctx context.Context, topic string) (int, error) {
	client := w.client(w.readTimeout())
	// Here we use the transport directly as an optimization to avoid the
	// construction of temporary request and response objects made by the
	// (*Client).Metadata API.
	//
	// It is expected that the transport will optimize this request by
	// caching recent results (the kafka.Transport types does).
	r, err := client.transport().RoundTrip(ctx, client.Addr, &metadataAPI.Request{
		TopicNames:             []string{topic},
		AllowAutoTopicCreation: w.AllowAutoTopicCreation,
	})
	if err != nil {
		return 0, err
	}
	for _, t := range r.(*metadataAPI.Response).Topics {
		if t.Name == topic {
			// This should always hit, unless kafka has a bug.
			if t.ErrorCode != 0 {
				return 0, Error(t.ErrorCode)
			}
			return len(t.Partitions), nil
		}
	}
	return 0, UnknownTopicOrPartition
}

func (w *Writer) client(timeout time.Duration) *Client {
	return &Client{
		Addr:      w.Addr,
		Transport: w.Transport,
		Timeout:   timeout,
	}
}

func (w *Writer) balancer() Balancer {
	if w.Balancer != nil {
		return w.Balancer
	}
	return &w.roundRobin
}

func (w *Writer) maxAttempts() int {
	if w.MaxAttempts > 0 {
		return w.MaxAttempts
	}
	// TODO: this is a very high default, if something has failed 9 times it
	// seems unlikely it will succeed on the 10th attempt. However, it does
	// carry the risk to greatly increase the volume of requests sent to the
	// kafka cluster. We should consider reducing this default (3?).
	return 10
}

func (w *Writer) writeBackoffMin() time.Duration {
	if w.WriteBackoffMin > 0 {
		return w.WriteBackoffMin
	}
	return 100 * time.Millisecond
}

func (w *Writer) writeBackoffMax() time.Duration {
	if w.WriteBackoffMax > 0 {
		return w.WriteBackoffMax
	}
	return 1 * time.Second
}

func (w *Writer) batchSize() int {
	if w.BatchSize > 0 {
		return w.BatchSize
	}
	return 100
}

func (w *Writer) batchBytes() int64 {
	if w.BatchBytes > 0 {
		return w.BatchBytes
	}
	return 1048576
}

func (w *Writer) batchTimeout() time.Duration {
	if w.BatchTimeout > 0 {
		return w.BatchTimeout
	}
	return 1 * time.Second
}

func (w *Writer) readTimeout() time.Duration {
	if w.ReadTimeout > 0 {
		return w.ReadTimeout
	}
	return 10 * time.Second
}

func (w *Writer) writeTimeout() time.Duration {
	if w.WriteTimeout > 0 {
		return w.WriteTimeout
	}
	return 10 * time.Second
}

func (w *Writer) withLogger(do func(Logger)) {
	if w.Logger != nil {
		do(w.Logger)
	}
}

func (w *Writer) withErrorLogger(do func(Logger)) {
	if w.ErrorLogger != nil {
		do(w.ErrorLogger)
	} else {
		w.withLogger(do)
	}
}

func (w *Writer) stats() *writerStats {
	w.once.Do(func() {
		// This field is not nil when the writer was constructed with NewWriter
		// to share the value with the dial function and count dials.
		if w.writerStats == nil {
			w.writerStats = new(writerStats)
		}
	})
	return w.writerStats
}

// writerIdempotence holds the producer identity shared by all the partitions
// of an idempotence-enabled Writer.
//
// Its fields are guarded by the Writer's mutex. Keeping the identity on the
// writer (and not on each partition) means that a single InitProducerId
// establishes the epoch and every partition stamps the same epoch on its
// batches.
type writerIdempotence struct {
	// established reports whether pid and epoch hold a valid identity. It is
	// guarded by the writer mutex, because establishing the identity is a
	// blocking network call that must happen at most once at a time.
	established bool

	// identity is the atomically published producer identity. Batches are
	// stamped from it while holding only the partition writer's mutex, so the
	// produce path never blocks on, or deadlocks with, the writer mutex.
	identity atomic.Value // idempotentIdentity

	// pending counts the partition writers currently writing a batch, and cond
	// is broadcast whenever pending reaches zero. The epoch cannot be
	// advanced while pending is non-zero, so a batch that is retried is always
	// sent with the epoch it was first sent with.
	pending int
	cond    *sync.Cond
}

// idempotentIdentity is an immutable snapshot of the producer identity and
// the generation it belongs to. The generation increases every time the epoch
// advances; a batch stamped with an older generation was never sent and its
// base sequence does not belong to the current epoch, so it must be failed
// instead of written.
type idempotentIdentity struct {
	pid        int64
	epoch      int16
	generation uint64
}

// producerIdentity returns the current producer identity, establishing it with
// an InitProducerId request when this is the first idempotent write.
//
// The identity is established while holding the writer mutex, so the first
// batch of a session cannot be enqueued before the producer id is known.
// A failed initialization is not cached: the next call retries.
func (w *Writer) producerIdentity(ctx context.Context) (BatchProducer, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.ensureIdentityLocked(ctx)
}

// ensureIdentityLocked returns the current identity, initializing it if
// needed. The caller must hold w.mutex.
func (w *Writer) ensureIdentityLocked(ctx context.Context) (BatchProducer, error) {
	id := &w.idempotent
	if !id.established {
		pid, epoch, err := w.initProducerID(ctx)
		if err != nil {
			return BatchProducer{}, &IdempotentProducerError{Cause: err}
		}
		id.established = true
		id.publish(pid, epoch)
	}
	ident := id.snapshot()
	return BatchProducer{ProducerID: ident.pid, ProducerEpoch: ident.epoch, BaseSequence: -1}, nil
}

// publish atomically stores a new producer identity and advances the
// generation. The caller must hold w.mutex.
func (id *writerIdempotence) publish(pid int64, epoch int16) {
	generation := uint64(1)
	if prev, ok := id.identity.Load().(idempotentIdentity); ok {
		generation = prev.generation + 1
	}
	id.identity.Store(idempotentIdentity{pid: pid, epoch: epoch, generation: generation})
}

// snapshot returns the current identity. It is safe to call without holding
// w.mutex.
func (id *writerIdempotence) snapshot() idempotentIdentity {
	v, _ := id.identity.Load().(idempotentIdentity)
	return v
}

// identitySnapshot returns the producer id and epoch a batch should be stamped
// with, and the generation they belong to.
func (w *Writer) identitySnapshot() (int64, int16, uint64) {
	ident := w.idempotent.snapshot()
	return ident.pid, ident.epoch, ident.generation
}

// initProducerID requests a new producer identity from the broker. An empty
// transactional id asks for an idempotent, non-transactional producer, which
// may be served by any broker.
func (w *Writer) initProducerID(ctx context.Context) (int64, int16, error) {
	res, err := w.client(w.writeTimeout()).InitProducerID(ctx, &InitProducerIDRequest{
		ProducerID:    -1,
		ProducerEpoch: -1,
	})
	if err != nil {
		return 0, 0, err
	}
	if res.Error != nil {
		return 0, 0, res.Error
	}
	if res.Producer == nil {
		return 0, 0, errors.New("kafka.(*Writer): InitProducerId returned no producer identity")
	}
	return int64(res.Producer.ProducerID), int16(res.Producer.ProducerEpoch), nil
}

// beginIdempotentBatch takes a reference on the producer epoch for the
// duration of a produce and returns the identity to send with it, plus a
// release function to call when the produce is over.
//
// The batch keeps the identity and base sequence it got when it was queued,
// so every retry resends exactly the same values. If the epoch was advanced
// before this batch started (a previous batch hit a fatal producer error and
// was failed), the batch's sequence belongs to the old epoch and cannot be
// sent; beginIdempotentBatch then returns an IdempotentProducerError and the
// caller fails the batch deterministically instead of producing a gap.
func (ptw *partitionWriter) beginIdempotentBatch(batch *writeBatch) (*BatchProducer, func(), error) {
	w := ptw.w
	ident := w.idempotent.snapshot()
	if !w.idempotent.established {
		return nil, nil, &IdempotentProducerError{Cause: errors.New("kafka.(*Writer): idempotent producer identity is not established")}
	}
	if batch.pseq == nil || batch.pseqGeneration != ident.generation {
		// The epoch advanced after this batch was queued; its base sequence
		// belongs to the old epoch and cannot be sent without a gap.
		return nil, nil, &IdempotentProducerError{Cause: errProducerEpochAdvanced}
	}

	w.mutex.Lock()
	id := &w.idempotent
	// Re-check under the mutex: an epoch advance may have begun between the
	// snapshot and acquiring the lock, in which case this batch is stale.
	if batch.pseq.ProducerEpoch != id.snapshot().epoch {
		w.mutex.Unlock()
		return nil, nil, &IdempotentProducerError{Cause: errProducerEpochAdvanced}
	}
	id.pending++
	p := *batch.pseq
	done := func() {
		w.mutex.Lock()
		id.pending--
		if id.pending == 0 && id.cond != nil {
			id.cond.Broadcast()
		}
		w.mutex.Unlock()
	}
	w.mutex.Unlock()
	return &p, done, nil
}

// advanceEpoch waits for the in-flight produces on the writer to finish, then
// moves to the next producer epoch with InitProducerId so that later batches
// use a fresh sequence space. Batches already queued under the previous epoch
// are failed by beginIdempotentBatch when their turn comes.
//
// It must not be called while holding w.mutex or ptw.mutex.
func (w *Writer) advanceEpoch() error {
	w.mutex.Lock()
	id := &w.idempotent
	if id.cond == nil {
		id.cond = sync.NewCond(&w.mutex)
	}
	for id.pending > 0 {
		id.cond.Wait()
	}
	// Everything that was flying with the old epoch has finished; request the
	// next epoch for the same producer id.
	current := id.snapshot()
	pid, epoch := current.pid, current.epoch
	w.mutex.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), w.writeTimeout())
	defer cancel()
	res, err := w.client(w.writeTimeout()).InitProducerID(ctx, &InitProducerIDRequest{
		ProducerID:    int(pid),
		ProducerEpoch: int(epoch),
	})
	if err != nil {
		return err
	}
	if res.Error != nil {
		return res.Error
	}
	if res.Producer == nil {
		return errors.New("kafka.(*Writer): InitProducerId returned no producer identity")
	}

	w.mutex.Lock()
	defer w.mutex.Unlock()
	// Another goroutine may have advanced the epoch first; keep the newer
	// identity in that case.
	latest := id.snapshot()
	newEpoch := int16(res.Producer.ProducerEpoch)
	if !latest.valid() || int64(res.Producer.ProducerID) == latest.pid && newEpoch > latest.epoch {
		id.publish(int64(res.Producer.ProducerID), newEpoch)
	}
	return nil
}

// valid reports whether the snapshot holds an established identity.
func (i idempotentIdentity) valid() bool { return i.generation != 0 }

// finalizeBatch delivers the result of a batch exactly once: it completes every
// waiter and calls the Completion handler. It returns false, without calling
// Completion again, if the batch had already been completed by a concurrent
// close or flush.
func (w *Writer) finalizeBatch(batch *writeBatch, err error) bool {
	first := false
	batch.once.Do(func() {
		batch.err = err
		close(batch.done)
		first = true
	})
	if !first {
		return false
	}
	if w.Completion != nil {
		w.Completion(batch.msgs, err)
	}
	return true
}

// Stats returns a snapshot of the writer stats since the last time the method
// was called, or since the writer was created if it is called for the first
// time.
//
// A typical use of this method is to spawn a goroutine that will periodically
// call Stats on a kafka writer and report the metrics to a stats collection
// system.
func (w *Writer) Stats() WriterStats {
	stats := w.stats()
	return WriterStats{
		Dials:           stats.dials.snapshot(),
		Writes:          stats.writes.snapshot(),
		Messages:        stats.messages.snapshot(),
		Bytes:           stats.bytes.snapshot(),
		Errors:          stats.errors.snapshot(),
		DialTime:        stats.dialTime.snapshotDuration(),
		BatchTime:       stats.batchTime.snapshotDuration(),
		BatchQueueTime:  stats.batchQueueTime.snapshotDuration(),
		WriteTime:       stats.writeTime.snapshotDuration(),
		WaitTime:        stats.waitTime.snapshotDuration(),
		Retries:         stats.retries.snapshot(),
		BatchSize:       stats.batchSize.snapshot(),
		BatchBytes:      stats.batchSizeBytes.snapshot(),
		MaxAttempts:     int64(w.maxAttempts()),
		WriteBackoffMin: w.writeBackoffMin(),
		WriteBackoffMax: w.writeBackoffMax(),
		MaxBatchSize:    int64(w.batchSize()),
		BatchTimeout:    w.batchTimeout(),
		ReadTimeout:     w.readTimeout(),
		WriteTimeout:    w.writeTimeout(),
		RequiredAcks:    int64(w.RequiredAcks),
		Async:           w.Async,
		Topic:           w.Topic,
	}
}

func (w *Writer) chooseTopic(msg Message) (string, error) {
	// w.Topic and msg.Topic are mutually exclusive, meaning only 1 must be set
	// otherwise we will return an error.
	if w.Topic != "" && msg.Topic != "" {
		return "", errors.New("kafka.(*Writer): Topic must not be specified for both Writer and Message")
	} else if w.Topic == "" && msg.Topic == "" {
		return "", errors.New("kafka.(*Writer): Topic must be specified for Writer or Message")
	}

	// now we choose the topic, depending on which one is not empty
	if msg.Topic != "" {
		return msg.Topic, nil
	}

	return w.Topic, nil
}

type batchQueue struct {
	queue []*writeBatch

	// Pointers are used here to make `go vet` happy, and avoid copying mutexes.
	// It may be better to revert these to non-pointers and avoid the copies in
	// a different way.
	mutex *sync.Mutex
	cond  *sync.Cond

	closed bool
}

func (b *batchQueue) Put(batch *writeBatch) bool {
	b.cond.L.Lock()
	defer b.cond.L.Unlock()
	defer b.cond.Broadcast()

	if b.closed {
		return false
	}
	b.queue = append(b.queue, batch)
	return true
}

func (b *batchQueue) Get() *writeBatch {
	b.cond.L.Lock()
	defer b.cond.L.Unlock()

	for len(b.queue) == 0 && !b.closed {
		b.cond.Wait()
	}

	if len(b.queue) == 0 {
		return nil
	}

	batch := b.queue[0]
	b.queue[0] = nil
	b.queue = b.queue[1:]

	return batch
}

func (b *batchQueue) Close() {
	b.cond.L.Lock()
	defer b.cond.L.Unlock()
	defer b.cond.Broadcast()

	b.closed = true
}

// drain removes and returns every batch still waiting in the queue. It is used
// to complete them deterministically when the queue is closed.
func (b *batchQueue) drain() []*writeBatch {
	b.cond.L.Lock()
	defer b.cond.L.Unlock()

	batches := b.queue
	b.queue = nil
	return batches
}

func newBatchQueue(initialSize int) batchQueue {
	bq := batchQueue{
		queue: make([]*writeBatch, 0, initialSize),
		mutex: &sync.Mutex{},
		cond:  &sync.Cond{},
	}

	bq.cond.L = bq.mutex

	return bq
}

// partitionWriter is a writer for a topic-partion pair. It maintains messaging order
// across batches of messages.
type partitionWriter struct {
	meta  topicPartition
	queue batchQueue

	mutex     sync.Mutex
	currBatch *writeBatch

	// seqEnd is the next idempotent producer sequence number to assign on this
	// partition. It is advanced when batches are handed to the write queue,
	// so a retried batch always resends the sequence it was first sent with.
	// Guarded by mutex; only used when the writer has idempotence enabled.
	seqEnd int32

	// seqGeneration is the producer generation seqEnd belongs to. When the
	// epoch advances, seqEnd restarts at zero for the new sequence space.
	seqGeneration uint64

	// queued holds the batches that were handed to the queue and not yet
	// completed. Guarded by queue.mutex so Close and Flush can inspect it
	// without racing with the write goroutine.
	queued map[*writeBatch]struct{}

	// reference to the writer that owns this batch. Used for the produce logic
	// as well as stat tracking
	w *Writer
}

func newPartitionWriter(w *Writer, key topicPartition) *partitionWriter {
	writer := &partitionWriter{
		meta:  key,
		queue: newBatchQueue(10),
		w:     w,
	}
	w.spawn(writer.writeBatches)
	return writer
}

func (ptw *partitionWriter) writeBatches() {
	for {
		batch := ptw.queue.Get()

		// The only time we can return nil is when the queue is closed
		// and empty. If the queue is closed that means
		// the Writer is closed so once we're here it's time to exit.
		if batch == nil {
			return
		}

		ptw.writeBatch(batch)
	}
}

func (ptw *partitionWriter) writeMessages(msgs []Message, indexes []int32) map[*writeBatch][]int32 {
	ptw.mutex.Lock()
	defer ptw.mutex.Unlock()

	batchSize := ptw.w.batchSize()
	batchBytes := ptw.w.batchBytes()

	var batches map[*writeBatch][]int32
	if !ptw.w.Async {
		batches = make(map[*writeBatch][]int32, 1)
	}

	for _, i := range indexes {
	assignMessage:
		batch := ptw.currBatch
		if batch == nil {
			batch = ptw.newWriteBatch()
			ptw.currBatch = batch
		}
		if !batch.add(msgs[i], batchSize, batchBytes) {
			ptw.enqueue(batch)
			ptw.currBatch = nil
			goto assignMessage
		}

		if batch.full(batchSize, batchBytes) {
			ptw.enqueue(batch)
			ptw.currBatch = nil
		}

		if !ptw.w.Async {
			batches[batch] = append(batches[batch], i)
		}
	}

	return batches
}

// stampIdentity records the producer identity and base sequence a queued batch
// must be sent with. It is called exactly when the batch is handed to the
// write queue, and at most once per batch, so the identity can never change
// under a retry or after an epoch bump.
func (ptw *partitionWriter) stampIdentity(batch *writeBatch) {
	if !ptw.w.EnableIdempotence {
		return
	}
	pid, epoch, generation := ptw.w.identitySnapshot()
	batch.pseq = &BatchProducer{ProducerID: pid, ProducerEpoch: epoch, BaseSequence: batch.baseSequence}
	batch.pseqGeneration = generation
}

// ptw.w can be accessed here because this is called with the lock ptw.mutex already held.
func (ptw *partitionWriter) newWriteBatch() *writeBatch {
	batch := newWriteBatch(time.Now(), ptw.w.batchTimeout())
	ptw.w.spawn(func() { ptw.awaitBatch(batch) })
	return batch
}

// awaitBatch waits for a batch to either fill up or time out.
// If the batch is full it only stops the timer, if the timer
// expires it will queue the batch for writing if needed.
func (ptw *partitionWriter) awaitBatch(batch *writeBatch) {
	select {
	case <-batch.timer.C:
		ptw.mutex.Lock()
		// detach the batch from the writer if we're still attached
		// and queue for writing.
		// Only the current batch can expire, all previous batches were already written to the queue.
		// If writeMesseages locks pw.mutex after the timer fires but before this goroutine
		// can lock pw.mutex it will either have filled the batch and enqueued it which will mean
		// pw.currBatch != batch so we just move on.
		// Otherwise, we detach the batch from the ptWriter and enqueue it for writing.
		if ptw.currBatch == batch {
			ptw.enqueue(batch)
			ptw.currBatch = nil
		}
		ptw.mutex.Unlock()
	case <-batch.ready:
		// The batch became full, it was removed from the ptwriter and its
		// ready channel was closed. We need to close the timer to avoid
		// having it leak until it expires.
		batch.timer.Stop()
	}
	stats := ptw.w.stats()
	stats.batchQueueTime.observe(int64(time.Since(batch.time)))
}

func (ptw *partitionWriter) writeBatch(batch *writeBatch) {
	stats := ptw.w.stats()
	stats.batchTime.observe(int64(time.Since(batch.time)))
	stats.batchSize.observe(int64(len(batch.msgs)))
	stats.batchSizeBytes.observe(batch.bytes)

	// The result of this batch is delivered exactly once: to the in-flight
	// WriteMessages (through complete) and to the Completion handler. Both are
	// skipped if the batch was already completed elsewhere, e.g. when a close
	// or flush timeout finalized it.
	if batch.isCompleted() {
		return
	}

	var res *ProduceResponse
	var err error
	key := ptw.meta

	// A batch sent with an idempotent producer keeps its identity and base
	// sequence across every attempt. beginIdempotentBatch freezes the epoch
	// for the duration of the produces below and rejects the batch if the
	// epoch moved on while it was queued, so a retry can never be confused
	// with a later batch.
	var producer *BatchProducer
	var endIdempotent func()
	if ptw.w.EnableIdempotence {
		var producerErr error
		producer, endIdempotent, producerErr = ptw.beginIdempotentBatch(batch)
		if producerErr != nil {
			ptw.w.finalizeBatch(batch, producerErr)
			return
		}
		defer func() {
			if endIdempotent != nil {
				endIdempotent()
			}
		}()
	}

	for attempt, maxAttempts := 0, ptw.w.maxAttempts(); attempt < maxAttempts; attempt++ {
		if attempt != 0 {
			stats.retries.observe(1)
			// TODO: should there be a way to asynchronously cancel this
			// operation?
			//
			// * If all goroutines that added message to this batch have stopped
			//   waiting for it, should we abort?
			//
			// * If the writer has been closed? It reduces the durability
			//   guarantees to abort, but may be better to avoid long wait times
			//   on close.
			//
			delay := backoff(attempt, ptw.w.writeBackoffMin(), ptw.w.writeBackoffMax())
			ptw.w.withLogger(func(log Logger) {
				log.Printf("backing off %s writing %d messages to %s (partition: %d)", delay, len(batch.msgs), key.topic, key.partition)
			})
			time.Sleep(delay)
		}

		ptw.w.withLogger(func(log Logger) {
			log.Printf("writing %d messages to %s (partition: %d)", len(batch.msgs), key.topic, key.partition)
		})

		start := time.Now()
		res, err = ptw.w.produce(key, batch, producer)

		stats.writes.observe(1)
		stats.messages.observe(int64(len(batch.msgs)))
		stats.bytes.observe(batch.bytes)
		// stats.writeTime used to report the duration of WriteMessages, but the
		// implementation was broken and reporting values in the nanoseconds
		// range. In kafka-go 0.4, we recylced this value to instead report the
		// duration of produce requests, and changed the stats.waitTime value to
		// report the time that kafka has throttled the requests for.
		stats.writeTime.observe(int64(time.Since(start)))

		if res != nil {
			err = res.Error
			stats.waitTime.observe(int64(res.Throttle))
		}

		if ptw.w.EnableIdempotence && isDuplicateProducerError(err) {
			// A previous attempt appended this exact batch; the broker
			// rejected the duplicate sequence number of the resend. The
			// records are stored exactly once, so report success (the
			// response carries the original base offset).
			err = nil
		}

		if err == nil {
			break
		}

		stats.errors.observe(1)

		ptw.w.withErrorLogger(func(log Logger) {
			log.Printf("error writing messages to %s (partition %d, attempt %d): %s", key.topic, key.partition, attempt, err)
		})

		// A resend is only safe when the broker still considers this
		// producer epoch valid and the error is retriable. If the epoch was
		// fenced or the producer identity is no longer known, retrying the
		// same sequence with the same epoch would either be rejected forever
		// or, worse, be applied after a newer producer took over. In that
		// case the batch fails deterministically and the epoch is advanced
		// so later batches never reuse a sequence that the broker attributes
		// to the old identity.
		if ptw.w.EnableIdempotence && isFatalProducerError(err) {
			// The producer epoch can no longer be used. Release this batch's
			// reference first (advanceEpoch waits for all references to be
			// released) and advance the epoch so later batches start from a
			// fresh sequence space. This batch keeps the broker error and is
			// not retried.
			if endIdempotent != nil {
				endIdempotent()
				endIdempotent = nil
			}
			if advanceErr := ptw.w.advanceEpoch(); advanceErr != nil {
				ptw.w.withErrorLogger(func(log Logger) {
					log.Printf("failed to advance producer epoch after error writing to %s (partition %d): %s", key.topic, key.partition, advanceErr)
				})
			}
			break
		}
		if !isTemporary(err) && !isTransientNetworkError(err) {
			break
		}
	}

	if res != nil {
		for i := range batch.msgs {
			m := &batch.msgs[i]
			m.Topic = key.topic
			m.Partition = int(key.partition)
			m.Offset = res.BaseOffset + int64(i)

			if m.Time.IsZero() {
				m.Time = res.LogAppendTime
			}
		}
	}

	// finalize reports the outcome to the Completion handler and to every
	// waiter. It returns false if the batch had already been completed (for
	// example by a concurrent close), in which case nothing is delivered a
	// second time.
	ptw.w.finalizeBatch(batch, err)
}

func (ptw *partitionWriter) close() {
	ptw.mutex.Lock()
	if ptw.currBatch != nil {
		batch := ptw.currBatch
		ptw.currBatch = nil
		ptw.enqueue(batch)
	}
	ptw.queue.Close()
	// Anything still queued will never be picked up now that the queue is
	// closed; fail it so the callers do not wait forever.
	pending := ptw.queue.drain()
	ptw.mutex.Unlock()

	for _, batch := range pending {
		ptw.w.finalizeBatch(batch, errWriterClosed)
	}
}

// flushCurrent hands the current partial batch to the write queue so a caller
// of Writer.Flush can wait for it.
func (ptw *partitionWriter) flushCurrent() {
	ptw.mutex.Lock()
	if ptw.currBatch != nil {
		batch := ptw.currBatch
		ptw.currBatch = nil
		ptw.enqueue(batch)
	}
	ptw.mutex.Unlock()
}

// failQueued completes every batch still waiting in the queue with err and
// returns them. Batches that were already taken by the write goroutine are not
// affected. It is used when Flush is canceled so queued records fail instead
// of being written after Flush returned.
func (ptw *partitionWriter) failQueued(err error) []*writeBatch {
	batches := ptw.queue.drain()
	for _, batch := range batches {
		ptw.w.finalizeBatch(batch, err)
	}
	return batches
}

// enqueue hands a batch to the write queue and records it as outstanding. The
// caller must hold ptw.mutex.
//
// With idempotence enabled this is also the moment the batch's base sequence
// and producer identity are fixed: from here on, every attempt to write the
// batch resends exactly these values. The sequence is assigned here rather
// than when the batch was created so that a partial batch kept open across
// writeMessages calls does not consume sequence numbers before it is actually
// sent; this is what keeps the sequence stream contiguous.
func (ptw *partitionWriter) enqueue(batch *writeBatch) {
	if ptw.w.EnableIdempotence {
		_, _, generation := ptw.w.identitySnapshot()
		if generation != ptw.seqGeneration {
			// The producer epoch advanced, so the sequence space starts over.
			// Batches still queued from the previous generation are failed
			// when they reach the front of the queue.
			ptw.seqEnd = 0
			ptw.seqGeneration = generation
		}
		batch.baseSequence = ptw.seqEnd
		ptw.seqEnd += int32(len(batch.msgs))
		ptw.stampIdentity(batch)
	}
	batch.trigger()
	if ptw.queue.Put(batch) {
		batch.queued = true
		ptw.trackLocked(batch)
	} else {
		// The queue is closed; the batch will never be written.
		batch.queued = true
		ptw.w.finalizeBatch(batch, errWriterClosed)
	}
}

// trackLocked records a batch as outstanding. The caller must hold the queue
// mutex.
func (ptw *partitionWriter) trackLocked(batch *writeBatch) {
	if ptw.queued == nil {
		ptw.queued = make(map[*writeBatch]struct{})
	}
	ptw.queued[batch] = struct{}{}
}

// outstanding returns the batches recorded as outstanding that have not been
// completed yet.
func (ptw *partitionWriter) outstanding() []*writeBatch {
	ptw.queue.cond.L.Lock()
	defer ptw.queue.cond.L.Unlock()

	batches := make([]*writeBatch, 0, len(ptw.queued))
	for batch := range ptw.queued {
		if batch.isCompleted() {
			delete(ptw.queued, batch)
			continue
		}
		batches = append(batches, batch)
	}
	return batches
}

type writeBatch struct {
	time  time.Time
	msgs  []Message
	size  int
	bytes int64
	ready chan struct{}
	done  chan struct{}
	timer *time.Timer

	// err and once guard the single completion of the batch. A batch is
	// completed at most once, whichever of the produce loop, Close, or a
	// flush timeout gets there first; every caller observes the same result.
	err  error
	once sync.Once

	// pseq is the idempotent producer identity and base sequence stamped on
	// every attempt to write this batch. It is nil when the writer does not
	// use idempotent delivery. Once set it never changes, so a retry can never
	// look like a different batch to the broker.
	pseq *BatchProducer

	// baseSequence is the idempotent producer base sequence assigned to this
	// batch when it was queued. It only has a meaning when EnableIdempotence
	// is set.
	baseSequence int32

	// queued is set once the batch was handed to the write queue.
	queued bool

	// pseqGeneration is the writer epoch generation pseq was created under.
	// A batch whose generation is stale is failed instead of written, because
	// its base sequence does not belong to the current epoch.
	pseqGeneration uint64
}

func newWriteBatch(now time.Time, timeout time.Duration) *writeBatch {
	return &writeBatch{
		time:  now,
		ready: make(chan struct{}),
		done:  make(chan struct{}),
		timer: time.NewTimer(timeout),
	}
}

func (b *writeBatch) add(msg Message, maxSize int, maxBytes int64) bool {
	bytes := int64(msg.totalSize())

	if b.size > 0 && (b.bytes+bytes) > maxBytes {
		return false
	}

	if cap(b.msgs) == 0 {
		b.msgs = make([]Message, 0, maxSize)
	}

	b.msgs = append(b.msgs, msg)
	b.size++
	b.bytes += bytes
	return true
}

func (b *writeBatch) full(maxSize int, maxBytes int64) bool {
	return b.size >= maxSize || b.bytes >= maxBytes
}

func (b *writeBatch) trigger() {
	close(b.ready)
}

// errWriterClosed is the deterministic error reported for records that were
// queued but can no longer be written because the writer was closed.
var errWriterClosed = errors.New("kafka: writer closed before the batch was written")

// isCompleted reports whether the batch already has a final result.
func (b *writeBatch) isCompleted() bool {
	select {
	case <-b.done:
		return true
	default:
		return false
	}
}

type writerRecords struct {
	msgs   []Message
	index  int
	record Record
	key    bytesReadCloser
	value  bytesReadCloser
}

func (r *writerRecords) ReadRecord() (*Record, error) {
	if r.index >= 0 && r.index < len(r.msgs) {
		m := &r.msgs[r.index]
		r.index++
		r.record = Record{
			Time:    m.Time,
			Headers: m.Headers,
		}
		if m.Key != nil {
			r.key.Reset(m.Key)
			r.record.Key = &r.key
		}
		if m.Value != nil {
			r.value.Reset(m.Value)
			r.record.Value = &r.value
		}
		return &r.record, nil
	}
	return nil, io.EOF
}

type bytesReadCloser struct{ bytes.Reader }

func (*bytesReadCloser) Close() error { return nil }

// A cache of []int values passed to balancers of writers, used to amortize the
// heap allocation of the partition index lists.
//
// With hindsight, the use of `...int` to pass the partition list to Balancers
// was not the best design choice: kafka partition numbers are monotonically
// increasing, we could have simply passed the number of partitions instead.
// If we ever revisit this API, we can hopefully remove this cache.
var partitionsCache atomic.Value

func loadCachedPartitions(numPartitions int) []int {
	partitions, ok := partitionsCache.Load().([]int)
	if ok && len(partitions) >= numPartitions {
		return partitions[:numPartitions]
	}

	const alignment = 128
	n := ((numPartitions / alignment) + 1) * alignment

	partitions = make([]int, n)
	for i := range partitions {
		partitions[i] = i
	}

	partitionsCache.Store(partitions)
	return partitions[:numPartitions]
}
