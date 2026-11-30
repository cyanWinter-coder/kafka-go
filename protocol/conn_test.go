package protocol

import (
	"strings"
	"testing"
)

// testAPI is an API key which is not registered by any sub-package, so it
// is bound to the zero version range (v0-v0) in these tests.
const testAPI = ApiKey(90)

func TestSelectVersion(t *testing.T) {
	tests := []struct {
		name      string
		brokerMin int16
		brokerMax int16
		version   int16
		ok        bool
	}{
		{name: "exact match", brokerMin: 0, brokerMax: 0, version: 0, ok: true},
		{name: "broker supports more", brokerMin: 0, brokerMax: 5, version: 0, ok: true},
		{name: "broker range above client", brokerMin: 1, brokerMax: 5, version: 0, ok: false},
		{name: "broker range below client", brokerMin: -1, brokerMax: -1, version: 0, ok: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// The test API key is registered with no API types, so it
			// supports exactly v0.
			v, ok := testAPI.SelectVersion(test.brokerMin, test.brokerMax)
			if ok != test.ok {
				t.Fatalf("expected ok=%v, got ok=%v (version=%d)", test.ok, ok, v)
			}
			if ok && v != test.version {
				t.Fatalf("expected version v%d, got v%d", test.version, v)
			}
		})
	}
}

func TestSelectVersionConnUnnegotiated(t *testing.T) {
	// A connection which has not performed API version negotiation falls
	// back to version zero to remain compatible with brokers which predate
	// the ApiVersions API.
	v, err := selectVersion(testAPI, nil)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if v != 0 {
		t.Fatalf("expected version v0, got v%d", v)
	}
}

func TestSelectVersionConnNotAdvertised(t *testing.T) {
	// Once version negotiation has happened, APIs that the broker did not
	// advertise must be rejected instead of silently defaulting to v0.
	_, err := selectVersion(testAPI, map[ApiKey]VersionRange{})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "did not advertise") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestSelectVersionConnNoOverlap(t *testing.T) {
	// The test binary supports v0 only for every API; a broker advertising
	// v1-v2 leaves no usable version.
	_, err := selectVersion(testAPI, map[ApiKey]VersionRange{
		testAPI: {MinVersion: 1, MaxVersion: 2},
	})
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "no compatible version") {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestSelectVersionConnOverlap(t *testing.T) {
	v, err := selectVersion(testAPI, map[ApiKey]VersionRange{
		testAPI: {MinVersion: 0, MaxVersion: 3},
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	// The client supports v0 only in this test binary, so v0 is the highest
	// common version.
	if v != 0 {
		t.Fatalf("expected version v0, got v%d", v)
	}
}
