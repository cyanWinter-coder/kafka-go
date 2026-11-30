package kafka

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"sort"
	"sync"
	"time"
)

// mockBroker is a minimal, in-process kafka broker used to exercise the
// Reader's prefetch and error-isolation behavior without requiring a real
// kafka cluster. It implements just enough of the wire protocol for the
// Reader's connection bootstrap and fetch loop:
//
//   - ApiVersions (v0)
//   - Metadata    (v1)
//   - ListOffsets (v1)
//   - Fetch       (v2)
type mockBroker struct {
	listener net.Listener
	host     string
	port     int

	mu         sync.Mutex
	closed     bool
	conns      map[net.Conn]struct{}
	partitions map[string]map[int][]Message // topic -> partition -> log
	// failPartitions makes every fetch on the given topic/partition return a
	// kafka error instead of records.
	failPartitions map[topicPartition]Error
	// fetchCh (when non-nil) receives one event per fetch request after the
	// response has been written.
	fetchCh chan mockFetchEvent
}

type mockFetchEvent struct {
	topic     string
	partition int
	offset    int64
}

func newMockBroker(t testLike) *mockBroker {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("mock broker listen: %v", err)
	}
	host, portStr := splitHostPort(l.Addr().String())
	port := 0
	fmt.Sscanf(portStr, "%d", &port)

	b := &mockBroker{
		listener:       l,
		host:           host,
		port:           port,
		conns:          map[net.Conn]struct{}{},
		partitions:     map[string]map[int][]Message{},
		failPartitions: map[topicPartition]Error{},
	}
	go b.serve()
	return b
}

// testLike is the subset of testing.T used by the mock broker.
type testLike interface {
	Helper()
	Fatalf(string, ...interface{})
	Logf(string, ...interface{})
}

func (b *mockBroker) address() string { return net.JoinHostPort(b.host, fmt.Sprint(b.port)) }

func (b *mockBroker) addPartition(topic string, partition int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ps, ok := b.partitions[topic]
	if !ok {
		ps = map[int][]Message{}
		b.partitions[topic] = ps
	}
	if _, ok := ps[partition]; !ok {
		ps[partition] = []Message{}
	}
}

func (b *mockBroker) produce(topic string, partition int, msgs ...Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ps, ok := b.partitions[topic]
	if !ok {
		ps = map[int][]Message{}
		b.partitions[topic] = ps
	}
	log := ps[partition]
	base := int64(len(log))
	for i, m := range msgs {
		m.Topic = topic
		m.Partition = partition
		m.Offset = base + int64(i)
		if m.Time.IsZero() {
			m.Time = time.Now()
		}
		log = append(log, m)
	}
	ps[partition] = log
}

func (b *mockBroker) failFetch(topic string, partition int, code Error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failPartitions[topicPartition{topic: topic, partition: int32(partition)}] = code
}

func (b *mockBroker) stop() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	conns := b.conns
	b.conns = map[net.Conn]struct{}{}
	b.mu.Unlock()

	b.listener.Close()
	for c := range conns {
		c.Close()
	}
}

func (b *mockBroker) serve() {
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			conn.Close()
			return
		}
		b.conns[conn] = struct{}{}
		b.mu.Unlock()
		go b.handle(conn)
	}
}

func (b *mockBroker) handle(conn net.Conn) {
	defer func() {
		conn.Close()
		b.mu.Lock()
		delete(b.conns, conn)
		b.mu.Unlock()
	}()

	r := bufio.NewReader(conn)
	for {
		hdr, body, err := readMockRequest(r)
		if err != nil {
			return
		}
		if err := b.dispatch(conn, hdr, body); err != nil {
			return
		}
	}
}

type mockRequestHeader struct {
	apiKey        int16
	apiVersion    int16
	correlationID int32
}

func readMockRequest(r *bufio.Reader) (mockRequestHeader, []byte, error) {
	var sizeBuf [4]byte
	if _, err := io.ReadFull(r, sizeBuf[:]); err != nil {
		return mockRequestHeader{}, nil, err
	}
	size := int32(binary.BigEndian.Uint32(sizeBuf[:]))
	if size < 8 {
		return mockRequestHeader{}, nil, fmt.Errorf("mock broker: request too small: %d", size)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return mockRequestHeader{}, nil, err
	}
	hdr := mockRequestHeader{
		apiKey:        int16(binary.BigEndian.Uint16(body[0:2])),
		apiVersion:    int16(binary.BigEndian.Uint16(body[2:4])),
		correlationID: int32(binary.BigEndian.Uint32(body[4:8])),
	}
	// skip the client id string (int16 length + bytes)
	idLen := int16(binary.BigEndian.Uint16(body[8:10]))
	rest := body[10:]
	if idLen >= 0 {
		rest = rest[int(idLen):]
	}
	return hdr, rest, nil
}

func (b *mockBroker) dispatch(conn net.Conn, hdr mockRequestHeader, body []byte) error {
	switch apiKey(hdr.apiKey) {
	case apiVersions:
		return b.writeApiVersions(conn, hdr)
	case metadata:
		return b.writeMetadata(conn, hdr, body)
	case listOffsets:
		return b.writeListOffsets(conn, hdr, body)
	case fetch:
		return b.writeFetch(conn, hdr, body)
	default:
		return fmt.Errorf("mock broker: unsupported api key %d", hdr.apiKey)
	}
}

func writeMockResponse(conn net.Conn, correlationID int32, payload request) error {
	var buf bytes.Buffer
	wb := &writeBuffer{w: &buf}
	wb.writeInt32(correlationID)
	payload.writeTo(wb)

	// The kafka frame size field counts every byte that follows it
	// (correlation ID + payload), but not the size field itself.
	var frame bytes.Buffer
	fw := &writeBuffer{w: &frame}
	fw.writeInt32(int32(buf.Len()))
	fw.Write(buf.Bytes())
	_, err := conn.Write(frame.Bytes())
	return err
}

// apiVersions response: errorCode(int16) + array of (key, min, max)
type mockApiVersionsResponse struct {
	keys []ApiVersion
}

func (r mockApiVersionsResponse) size() int32 {
	return 2 + 4 + int32(len(r.keys))*6
}

func (r mockApiVersionsResponse) writeTo(wb *writeBuffer) {
	wb.writeInt16(0)
	wb.writeInt32(int32(len(r.keys)))
	for _, k := range r.keys {
		wb.writeInt16(k.ApiKey)
		wb.writeInt16(k.MinVersion)
		wb.writeInt16(k.MaxVersion)
	}
}

func (b *mockBroker) writeApiVersions(conn net.Conn, hdr mockRequestHeader) error {
	return writeMockResponse(conn, hdr.correlationID, mockApiVersionsResponse{
		keys: []ApiVersion{
			{ApiKey: int16(metadata), MinVersion: 0, MaxVersion: 6},
			{ApiKey: int16(fetch), MinVersion: 0, MaxVersion: 2},
			{ApiKey: int16(listOffsets), MinVersion: 0, MaxVersion: 1},
		},
	})
}

// metadata request v1 body: array of topic names
func readMockStringArray(body []byte) ([]string, []byte) {
	n := int(int32(binary.BigEndian.Uint32(body[:4])))
	body = body[4:]
	topics := make([]string, 0, n)
	for i := 0; i < n; i++ {
		l := int(int16(binary.BigEndian.Uint16(body[:2])))
		body = body[2:]
		topics = append(topics, string(body[:l]))
		body = body[l:]
	}
	return topics, body
}

func (b *mockBroker) writeMetadata(conn net.Conn, hdr mockRequestHeader, body []byte) error {
	topics, _ := readMockStringArray(body)

	b.mu.Lock()
	broker := mockBrokerMetadata{NodeID: 1, Host: b.host, Port: int32(b.port), Rack: ""}

	var topicMetas []mockTopicMetadata
	if len(topics) == 0 {
		for t, ps := range b.partitions {
			topicMetas = append(topicMetas, b.topicMetadata(t, ps))
		}
		sort.Slice(topicMetas, func(i, j int) bool { return topicMetas[i].TopicName < topicMetas[j].TopicName })
	} else {
		for _, t := range topics {
			ps, ok := b.partitions[t]
			if !ok {
				topicMetas = append(topicMetas, mockTopicMetadata{
					TopicErrorCode: int16(UnknownTopicOrPartition),
					TopicName:      t,
				})
				continue
			}
			topicMetas = append(topicMetas, b.topicMetadata(t, ps))
		}
	}
	b.mu.Unlock()

	brokers := []mockBrokerMetadata{broker}
	if hdr.apiVersion >= int16(v6) {
		return writeMockResponse(conn, hdr.correlationID, mockMetadataResponseV6{
			Brokers:      brokers,
			ControllerID: 1,
			Topics:       toMockTopicMetadataV6(topicMetas),
		})
	}

	return writeMockResponse(conn, hdr.correlationID, mockMetadataResponse{
		Brokers:      brokers,
		ControllerID: 1,
		Topics:       topicMetas,
	})
}

func toMockTopicMetadataV6(in []mockTopicMetadata) []mockTopicMetadataV6 {
	out := make([]mockTopicMetadataV6, 0, len(in))
	for _, t := range in {
		parts := make([]mockPartitionMetadataV6, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			parts = append(parts, mockPartitionMetadataV6{
				PartitionErrorCode: p.PartitionErrorCode,
				PartitionID:        p.PartitionID,
				Leader:             p.Leader,
				Replicas:           p.Replicas,
				Isr:                p.Isr,
			})
		}
		out = append(out, mockTopicMetadataV6{
			TopicErrorCode: t.TopicErrorCode,
			TopicName:      t.TopicName,
			Internal:       t.Internal,
			Partitions:     parts,
		})
	}
	return out
}

// mockBrokerMetadata matches the metadata v1 broker wire layout. The library's
// brokerMetadataV1.size() under-counts the Port field, so the mock declares
// its own type with a correct size().
type mockBrokerMetadata struct {
	NodeID int32
	Host   string
	Port   int32
	Rack   string
}

func (b mockBrokerMetadata) size() int32 {
	return 4 + sizeofString(b.Host) + 4 + sizeofString(b.Rack)
}

func (b mockBrokerMetadata) writeTo(wb *writeBuffer) {
	wb.writeInt32(b.NodeID)
	wb.writeString(b.Host)
	wb.writeInt32(b.Port)
	wb.writeString(b.Rack)
}

type mockMetadataResponse struct {
	Brokers      []mockBrokerMetadata
	ControllerID int32
	Topics       []mockTopicMetadata
}

func (r mockMetadataResponse) size() int32 {
	n := int32(4)
	for i := range r.Brokers {
		n += r.Brokers[i].size()
	}
	for i := range r.Topics {
		n += r.Topics[i].size()
	}
	return n
}

func (r mockMetadataResponse) writeTo(wb *writeBuffer) {
	wb.writeArray(len(r.Brokers), func(i int) { r.Brokers[i].writeTo(wb) })
	wb.writeInt32(r.ControllerID)
	wb.writeArray(len(r.Topics), func(i int) { r.Topics[i].writeTo(wb) })
}

// mockMetadataResponseV6 matches metadata v6: an extra ThrottleTime prefix,
// a nullable ClusterID and OfflineReplicas arrays on each partition.
type mockMetadataResponseV6 struct {
	ThrottleTimeMs int32
	Brokers        []mockBrokerMetadata
	ClusterID      *string
	ControllerID   int32
	Topics         []mockTopicMetadataV6
}

func (r mockMetadataResponseV6) size() int32 {
	n := int32(4 + 4)
	for i := range r.Brokers {
		n += r.Brokers[i].size()
	}
	// The client decodes ClusterID through reflection as a plain (non-nullable)
	// string, so always serialize it as a length-prefixed (possibly empty)
	// string rather than a nullable one.
	clusterID := ""
	if r.ClusterID != nil {
		clusterID = *r.ClusterID
	}
	n += 2 + int32(len(clusterID))
	for i := range r.Topics {
		n += r.Topics[i].size()
	}
	return n
}

func (r mockMetadataResponseV6) writeTo(wb *writeBuffer) {
	wb.writeInt32(r.ThrottleTimeMs)
	wb.writeArray(len(r.Brokers), func(i int) { r.Brokers[i].writeTo(wb) })
	clusterID := ""
	if r.ClusterID != nil {
		clusterID = *r.ClusterID
	}
	wb.writeString(clusterID)
	wb.writeInt32(r.ControllerID)
	wb.writeArray(len(r.Topics), func(i int) { r.Topics[i].writeTo(wb) })
}

type mockPartitionMetadataV6 struct {
	PartitionErrorCode int16
	PartitionID        int32
	Leader             int32
	Replicas           []int32
	Isr                []int32
	OfflineReplicas    []int32
}

func (p mockPartitionMetadataV6) size() int32 {
	return 2 + 4 + 4 +
		4 + int32(len(p.Replicas))*4 +
		4 + int32(len(p.Isr))*4 +
		4 + int32(len(p.OfflineReplicas))*4
}

func (p mockPartitionMetadataV6) writeTo(wb *writeBuffer) {
	wb.writeInt16(p.PartitionErrorCode)
	wb.writeInt32(p.PartitionID)
	wb.writeInt32(p.Leader)
	wb.writeInt32Array(p.Replicas)
	wb.writeInt32Array(p.Isr)
	wb.writeInt32Array(p.OfflineReplicas)
}

type mockTopicMetadataV6 struct {
	TopicErrorCode int16
	TopicName      string
	Internal       bool
	Partitions     []mockPartitionMetadataV6
}

func (t mockTopicMetadataV6) size() int32 {
	n := int32(2+1) + sizeofString(t.TopicName) + 4
	for i := range t.Partitions {
		n += t.Partitions[i].size()
	}
	return n
}

func (t mockTopicMetadataV6) writeTo(wb *writeBuffer) {
	wb.writeInt16(t.TopicErrorCode)
	wb.writeString(t.TopicName)
	wb.writeBool(t.Internal)
	wb.writeArray(len(t.Partitions), func(i int) { t.Partitions[i].writeTo(wb) })
}

func (b *mockBroker) topicMetadata(topic string, ps map[int][]Message) mockTopicMetadata {
	ids := make([]int, 0, len(ps))
	for id := range ps {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	parts := make([]mockPartitionMetadata, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, mockPartitionMetadata{
			PartitionID: int32(id),
			Leader:      1,
			Replicas:    []int32{1},
			Isr:         []int32{1},
		})
	}
	return mockTopicMetadata{TopicName: topic, Partitions: parts}
}

type mockPartitionMetadata struct {
	PartitionErrorCode int16
	PartitionID        int32
	Leader             int32
	Replicas           []int32
	Isr                []int32
}

func (p mockPartitionMetadata) size() int32 {
	return 2 + 4 + 4 +
		4 + int32(len(p.Replicas))*4 +
		4 + int32(len(p.Isr))*4
}

func (p mockPartitionMetadata) writeTo(wb *writeBuffer) {
	wb.writeInt16(p.PartitionErrorCode)
	wb.writeInt32(p.PartitionID)
	wb.writeInt32(p.Leader)
	wb.writeInt32Array(p.Replicas)
	wb.writeInt32Array(p.Isr)
}

type mockTopicMetadata struct {
	TopicErrorCode int16
	TopicName      string
	Internal       bool
	Partitions     []mockPartitionMetadata
}

func (t mockTopicMetadata) size() int32 {
	n := int32(2+1) + sizeofString(t.TopicName) + 4
	for i := range t.Partitions {
		n += t.Partitions[i].size()
	}
	return n
}

func (t mockTopicMetadata) writeTo(wb *writeBuffer) {
	wb.writeInt16(t.TopicErrorCode)
	wb.writeString(t.TopicName)
	wb.writeBool(t.Internal)
	wb.writeArray(len(t.Partitions), func(i int) { t.Partitions[i].writeTo(wb) })
}

// listOffsets request v1: ReplicaID(int32) + array of topics, each
// topic name + array of (partition int32, timestamp int64)
func (b *mockBroker) writeListOffsets(conn net.Conn, hdr mockRequestHeader, body []byte) error {
	body = body[4:] // ReplicaID
	nTopics := int(int32(binary.BigEndian.Uint32(body[:4])))
	body = body[4:]

	// The v1 response body is the topic array directly (no leading wrapper).
	resp := listOffsetResponseV1{}

	for i := 0; i < nTopics; i++ {
		nameLen := int(int16(binary.BigEndian.Uint16(body[:2])))
		body = body[2:]
		topic := string(body[:nameLen])
		body = body[nameLen:]

		nParts := int(int32(binary.BigEndian.Uint32(body[:4])))
		body = body[4:]

		var offsets []partitionOffsetV1
		for j := 0; j < nParts; j++ {
			partition := int(int32(binary.BigEndian.Uint32(body[:4])))
			body = body[4:]
			timestamp := int64(binary.BigEndian.Uint64(body[:8]))
			body = body[8:]

			b.mu.Lock()
			log := b.partitions[topic][partition]
			last := int64(len(log))
			b.mu.Unlock()

			off := timestamp
			switch timestamp {
			case FirstOffset:
				off = 0
			case LastOffset:
				off = last
			}
			offsets = append(offsets, partitionOffsetV1{
				Partition: int32(partition),
				Timestamp: timestamp,
				Offset:    off,
			})
		}
		resp = append(resp, listOffsetResponseTopicV1{
			TopicName:        topic,
			PartitionOffsets: offsets,
		})
	}

	return writeMockResponse(conn, hdr.correlationID, resp)
}

// fetch request v2: ReplicaID(int32) MaxWait(int32) MinBytes(int32) +
// array of topics(name + array of (partition int32, offset int64, maxBytes int32))
func (b *mockBroker) writeFetch(conn net.Conn, hdr mockRequestHeader, body []byte) error {
	body = body[12:] // ReplicaID, MaxWaitTime, MinBytes
	nTopics := int(int32(binary.BigEndian.Uint32(body[:4])))
	body = body[4:]

	var respTopics []mockFetchTopic

	for i := 0; i < nTopics; i++ {
		nameLen := int(int16(binary.BigEndian.Uint16(body[:2])))
		body = body[2:]
		topic := string(body[:nameLen])
		body = body[nameLen:]

		nParts := int(int32(binary.BigEndian.Uint32(body[:4])))
		body = body[4:]

		var parts []mockFetchPartition
		for j := 0; j < nParts; j++ {
			partition := int(int32(binary.BigEndian.Uint32(body[:4])))
			body = body[4:]
			offset := int64(binary.BigEndian.Uint64(body[:8]))
			body = body[8:]
			body = body[4:] // MaxBytes

			b.mu.Lock()
			if code, fail := b.failPartitions[topicPartition{topic: topic, partition: int32(partition)}]; fail {
				b.mu.Unlock()
				parts = append(parts, mockFetchPartition{
					Partition: int32(partition),
					ErrorCode: int16(code),
				})
				if b.fetchCh != nil {
					b.fetchCh <- mockFetchEvent{topic: topic, partition: partition, offset: offset}
				}
				continue
			}

			log := b.partitions[topic][partition]
			highWaterMark := int64(len(log))
			set := make(messageSet, 0, len(log)-int(offset))
			for k := int(offset); k < len(log); k++ {
				m := log[k]
				msg := message{
					MagicByte: 1,
					Timestamp: timestamp(m.Time),
					Key:       m.Key,
					Value:     m.Value,
				}
				msg.CRC = msg.crc32(&crc32Writer{table: crc32.IEEETable})
				set = append(set, messageSetItem{
					Offset:      m.Offset,
					MessageSize: msg.size(),
					Message:     msg,
				})
			}
			b.mu.Unlock()

			parts = append(parts, mockFetchPartition{
				Partition:           int32(partition),
				HighwaterMarkOffset: highWaterMark,
				MessageSet:          set,
			})
			if b.fetchCh != nil {
				b.fetchCh <- mockFetchEvent{topic: topic, partition: partition, offset: offset}
			}
		}

		respTopics = append(respTopics, mockFetchTopic{
			TopicName:  topic,
			Partitions: parts,
		})
	}

	return writeMockResponse(conn, hdr.correlationID, mockFetchResponse{Topics: respTopics})
}

// mockFetchPartition mirrors fetchResponsePartitionV2 on the wire.
type mockFetchPartition struct {
	Partition           int32
	ErrorCode           int16
	HighwaterMarkOffset int64
	MessageSet          messageSet
}

func (p mockFetchPartition) size() int32 {
	return 4 + 2 + 8 + 4 + p.MessageSet.size()
}

func (p mockFetchPartition) writeTo(wb *writeBuffer) {
	wb.writeInt32(p.Partition)
	wb.writeInt16(p.ErrorCode)
	wb.writeInt64(p.HighwaterMarkOffset)
	wb.writeInt32(p.MessageSet.size())
	p.MessageSet.writeTo(wb)
}

type mockFetchTopic struct {
	TopicName  string
	Partitions []mockFetchPartition
}

func (t mockFetchTopic) size() int32 {
	n := sizeofString(t.TopicName)
	for i := range t.Partitions {
		n += t.Partitions[i].size()
	}
	return n
}

func (t mockFetchTopic) writeTo(wb *writeBuffer) {
	wb.writeString(t.TopicName)
	wb.writeArray(len(t.Partitions), func(i int) { t.Partitions[i].writeTo(wb) })
}

type mockFetchResponse struct {
	ThrottleTime int32
	Topics       []mockFetchTopic
}

func (r mockFetchResponse) size() int32 {
	n := int32(4)
	for i := range r.Topics {
		n += r.Topics[i].size()
	}
	return n
}

func (r mockFetchResponse) writeTo(wb *writeBuffer) {
	wb.writeInt32(r.ThrottleTime)
	wb.writeArray(len(r.Topics), func(i int) { r.Topics[i].writeTo(wb) })
}
