package atlastoken

import "testing"

// TestAtlasURLMustBeHTTPS: the Atlas service token goes in a header on every
// call, so the Atlas URL must be https, with no exception for an in-cluster
// or loopback host.
func TestAtlasURLMustBeHTTPS(t *testing.T) {
	for _, tc := range []struct {
		url string
		ok  bool
	}{
		{"https://atlas.example.com", true},
		{"https://atlas.example.com:8443/prefix", true},
		{"HTTPS://atlas.example.com", true},
		{"https://atlas.example.com.", true},
		{"http://atlas.example.com", false},
		{"http://atlas.saturn.svc", false},
		{"http://atlas.saturn.svc.cluster.local:8000", false},
		{"http://saturn-cloud-service.saturn.svc.cluster.local:8888", false},
		{"http://localhost:8000", false},
		{"http://127.0.0.1:41234", false},
		{"http://[::1]:9000", false},
		{"ftp://atlas.example.com", false},
		{"atlas.example.com", false},
		{"https://", false},
	} {
		err := CheckAtlasURL(tc.url)
		if tc.ok && err != nil {
			t.Errorf("CheckAtlasURL(%q) = %v, want accepted", tc.url, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("CheckAtlasURL(%q) accepted, want refused", tc.url)
		}
	}
}
