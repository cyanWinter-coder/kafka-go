package kafka

import "testing"

func TestAPIVersionMapNegotiate(t *testing.T) {
	tests := []struct {
		name      string
		versions  apiVersionMap
		key       apiKey
		supported []apiVersion
		expect    apiVersion
	}{
		{
			name: "highest common version",
			versions: apiVersionMap{
				fetch: {ApiKey: int16(fetch), MinVersion: 0, MaxVersion: 10},
			},
			key:       fetch,
			supported: []apiVersion{v2, v5, v10},
			expect:    v10,
		},
		{
			name: "broker maximum below client maximum",
			versions: apiVersionMap{
				fetch: {ApiKey: int16(fetch), MinVersion: 0, MaxVersion: 7},
			},
			key:       fetch,
			supported: []apiVersion{v2, v5, v10},
			expect:    v5,
		},
		{
			name: "client versions below broker minimum",
			versions: apiVersionMap{
				fetch: {ApiKey: int16(fetch), MinVersion: 5, MaxVersion: 7},
			},
			key:       fetch,
			supported: []apiVersion{v2},
			expect:    -1,
		},
		{
			name: "client versions above broker maximum",
			versions: apiVersionMap{
				fetch: {ApiKey: int16(fetch), MinVersion: 0, MaxVersion: 1},
			},
			key:       fetch,
			supported: []apiVersion{v2, v5},
			expect:    -1,
		},
		{
			name:      "api not advertised by the broker",
			versions:  apiVersionMap{},
			key:       fetch,
			supported: []apiVersion{v2, v5, v10},
			expect:    -1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if v := test.versions.negotiate(test.key, test.supported...); v != test.expect {
				t.Fatalf("expected version %d, got %d", test.expect, v)
			}
		})
	}
}
