package protocol_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/apiversions"
)

// appendInt32 appends a big-endian int32 to b.
func appendInt32(b []byte, v int32) []byte {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], uint32(v))
	return append(b, buf[:]...)
}

// appendInt16 appends a big-endian int16 to b.
func appendInt16(b []byte, v int16) []byte {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], uint16(v))
	return append(b, buf[:]...)
}

// apiVersionsV0Frame builds an ApiVersions v0 response frame with the given
// correlation id and an empty set of API keys.
func apiVersionsV0Frame(correlationID int32) []byte {
	body := appendInt16(nil, 0) // error code
	body = appendInt32(body, 0) // api keys array length
	frame := appendInt32(nil, int32(len(body)+4))
	frame = appendInt32(frame, correlationID)
	return append(frame, body...)
}

func TestSelectVersionWithRegisteredApi(t *testing.T) {
	// The apiversions package registers the ApiVersions API with support
	// for v0-v2.
	tests := []struct {
		name      string
		brokerMin int16
		brokerMax int16
		version   int16
		ok        bool
	}{
		{name: "full overlap", brokerMin: 0, brokerMax: 2, version: 2, ok: true},
		{name: "broker supports more", brokerMin: 0, brokerMax: 7, version: 2, ok: true},
		{name: "broker supports less", brokerMin: 0, brokerMax: 1, version: 1, ok: true},
		{name: "broker minimum above client maximum", brokerMin: 3, brokerMax: 5, ok: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			v, ok := protocol.ApiVersions.SelectVersion(test.brokerMin, test.brokerMax)
			if ok != test.ok {
				t.Fatalf("expected ok=%v, got ok=%v (version=%d)", test.ok, ok, v)
			}
			if ok && v != test.version {
				t.Fatalf("expected version v%d, got v%d", test.version, v)
			}
		})
	}
}

func TestReadResponseDecodeError(t *testing.T) {
	// A frame which declares a full ApiVersions v0 response but is
	// truncated right after the error code: decoding must fail with a
	// DecodeError carrying the API, version, and remaining length instead
	// of a generic EOF.
	frame := apiVersionsV0Frame(7)
	frame = frame[:len(frame)-4] // drop the api keys array length

	correlationID, _, err := protocol.ReadResponse(bytes.NewReader(frame), protocol.ApiVersions, 0)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	var decodeErr *protocol.DecodeError
	if !errors.As(err, &decodeErr) {
		t.Fatalf("expected a *protocol.DecodeError, got %T (%v)", err, err)
	}
	if decodeErr.ApiKey != protocol.ApiVersions {
		t.Errorf("expected api key %s, got %s", protocol.ApiVersions, decodeErr.ApiKey)
	}
	if decodeErr.ApiVersion != 0 {
		t.Errorf("expected api version 0, got %d", decodeErr.ApiVersion)
	}
	if decodeErr.Remain != 4 {
		t.Errorf("expected 4 remaining bytes, got %d", decodeErr.Remain)
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("expected the error to wrap io.ErrUnexpectedEOF, got %v", err)
	}
	if correlationID != 7 {
		t.Errorf("expected correlation id 7, got %d", correlationID)
	}
}

func TestReadResponseUnsupportedVersionDrainsFrame(t *testing.T) {
	// Asking for a version outside of the negotiated range must not leave
	// the response bytes on the wire: the frame (including the correlation
	// id) is fully consumed so the connection stays synchronized.
	frame := apiVersionsV0Frame(42)
	r := bytes.NewReader(frame)

	correlationID, _, err := protocol.ReadResponse(r, protocol.ApiVersions, 99)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	var decodeErr *protocol.DecodeError
	if !errors.As(err, &decodeErr) {
		t.Fatalf("expected a *protocol.DecodeError, got %T (%v)", err, err)
	}
	if decodeErr.ApiKey != protocol.ApiVersions || decodeErr.ApiVersion != 99 {
		t.Errorf("expected ApiVersions v99, got %s v%d", decodeErr.ApiKey, decodeErr.ApiVersion)
	}
	if !strings.Contains(err.Error(), "not in range") {
		t.Errorf("expected the error to describe the supported range, got %v", err)
	}
	if correlationID != 42 {
		t.Errorf("expected correlation id 42, got %d", correlationID)
	}
	if r.Len() != 0 {
		t.Errorf("expected the response frame to be fully consumed, %d bytes remain", r.Len())
	}
}

func TestReadResponseUnknownApiKeyDrainsFrame(t *testing.T) {
	frame := apiVersionsV0Frame(3)
	r := bytes.NewReader(frame)

	correlationID, _, err := protocol.ReadResponse(r, protocol.ApiKey(999), 0)
	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	var decodeErr *protocol.DecodeError
	if !errors.As(err, &decodeErr) {
		t.Fatalf("expected a *protocol.DecodeError, got %T (%v)", err, err)
	}
	if correlationID != 3 {
		t.Errorf("expected correlation id 3, got %d", correlationID)
	}
	if r.Len() != 0 {
		t.Errorf("expected the response frame to be fully consumed, %d bytes remain", r.Len())
	}
}

func TestReadResponseToleratesUnknownTrailingFields(t *testing.T) {
	// A broker answering with trailing fields that the client does not know
	// about (for example fields added by a newer version of the API) must
	// not be treated as a truncation: the known fields are decoded and the
	// unknown tail is consumed.
	frame := apiVersionsV0Frame(9)
	frame = append(frame, 1, 2, 3) // unknown trailing fields
	binary.BigEndian.PutUint32(frame[:4], uint32(len(frame)-4))

	r := bytes.NewReader(frame)
	correlationID, msg, err := protocol.ReadResponse(r, protocol.ApiVersions, 0)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if correlationID != 9 {
		t.Errorf("expected correlation id 9, got %d", correlationID)
	}
	res, ok := msg.(*apiversions.Response)
	if !ok {
		t.Fatalf("expected a *apiversions.Response, got %T", msg)
	}
	if res.ErrorCode != 0 || len(res.ApiKeys) != 0 {
		t.Errorf("unexpected response content: %+v", res)
	}
	if r.Len() != 0 {
		t.Errorf("expected the response frame to be fully consumed, %d bytes remain", r.Len())
	}
}

func TestConnRoundTripUsesNegotiatedVersion(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()

	pc := protocol.NewConn(client, "test-client")
	pc.SetVersions(map[protocol.ApiKey]protocol.VersionRange{
		protocol.ApiVersions: {MinVersion: 0, MaxVersion: 1},
	})

	go func() {
		defer server.Close()

		// Read the request frame.
		var sizeBuf [4]byte
		if _, err := io.ReadFull(server, sizeBuf[:]); err != nil {
			t.Errorf("reading request size: %v", err)
			return
		}
		size := binary.BigEndian.Uint32(sizeBuf[:])
		body := make([]byte, size)
		if _, err := io.ReadFull(server, body); err != nil {
			t.Errorf("reading request body: %v", err)
			return
		}

		apiKey := int16(binary.BigEndian.Uint16(body[0:2]))
		apiVersion := int16(binary.BigEndian.Uint16(body[2:4]))
		correlationID := int32(binary.BigEndian.Uint32(body[4:8]))

		if protocol.ApiKey(apiKey) != protocol.ApiVersions {
			t.Errorf("expected api key %s, got %d", protocol.ApiVersions, apiKey)
		}
		if apiVersion != 1 {
			t.Errorf("expected the request to be encoded with the negotiated version v1, got v%d", apiVersion)
		}

		// Write an ApiVersions v1 response: error code, empty api keys
		// array, throttle time.
		resBody := appendInt16(nil, 0)
		resBody = appendInt32(resBody, 0)
		resBody = appendInt32(resBody, 0)
		frame := appendInt32(nil, int32(len(resBody)+4))
		frame = appendInt32(frame, correlationID)
		frame = append(frame, resBody...)
		if _, err := server.Write(frame); err != nil {
			t.Errorf("writing response: %v", err)
		}
	}()

	msg, err := pc.RoundTrip(&apiversions.Request{})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if _, ok := msg.(*apiversions.Response); !ok {
		t.Fatalf("expected a *apiversions.Response, got %T", msg)
	}
}

func TestConnRoundTripRejectsUnadvertisedApi(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	pc := protocol.NewConn(client, "test-client")
	pc.SetVersions(map[protocol.ApiKey]protocol.VersionRange{})

	_, err := pc.RoundTrip(&apiversions.Request{})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "did not advertise") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestConnRoundTripRejectsIncompatibleVersionRange(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	pc := protocol.NewConn(client, "test-client")
	pc.SetVersions(map[protocol.ApiKey]protocol.VersionRange{
		// The client supports ApiVersions v0-v2.
		protocol.ApiVersions: {MinVersion: 3, MaxVersion: 4},
	})

	_, err := pc.RoundTrip(&apiversions.Request{})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "no compatible version") {
		t.Fatalf("unexpected error message: %v", err)
	}
}
