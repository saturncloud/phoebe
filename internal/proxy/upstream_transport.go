package proxy

import "net/http"

// upstreamIdleConnsPerHost is how many idle connections phoebe keeps open to
// each upstream engine for reuse. Go's default transport keeps 2, so with more
// requests in flight than that nearly every forward opened a new TCP connection
// and dropped it after the response. For short requests (one embedding query
// takes about 3 ms on the GPU) the connection set-up then dominates: on uk2 a
// NIM embedding endpoint served about 900 queries/s through phoebe against
// 11,609 directly, with p99 latency 726 ms against 14.5 ms (issue #66). The
// value is above the number of requests one endpoint realistically has in
// flight through one phoebe replica.
const upstreamIdleConnsPerHost = 512

// upstreamMaxIdleConns bounds the idle connections kept across all upstreams,
// so many endpoints with bursts cannot hold an unbounded number open. Idle
// connections still close after the default transport's IdleConnTimeout.
const upstreamMaxIdleConns = 4096

// upstreamTransport is the one transport every forward to an engine uses (the
// metered forward and the wake probes, which wrap it). It is shared, so
// connections are reused across requests. Everything else is the default
// transport's: dial and TLS timeouts, proxy from the environment, and
// IdleConnTimeout.
var upstreamTransport = newUpstreamTransport()

func newUpstreamTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConnsPerHost = upstreamIdleConnsPerHost
	t.MaxIdleConns = upstreamMaxIdleConns
	return t
}
