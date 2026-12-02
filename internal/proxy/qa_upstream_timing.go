package proxy

// QA ONLY (issue 66, never merge): how long phoebe waits on the engine, to
// split phoebe's request time into the upstream call and everything around it.

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// qaUpstreamPhaseSeconds splits the time to response headers into its parts:
// conn_wait (GetConn to GotConn: pool or dial), write (GotConn to WroteRequest)
// and server (WroteRequest to the first response byte). qaUpstreamConns counts
// connections by whether they were reused.
var qaUpstreamPhaseSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Namespace: metricsNamespace,
	Name:      "qa_upstream_phase_seconds",
	Help:      "QA only: parts of the time to response headers.",
	Buckets:   []float64{.0001, .0005, .001, .002, .004, .006, .008, .01, .015, .02, .03, .05, .1, .25, .5},
}, []string{"phase"})

var qaUpstreamConns = prometheus.NewCounterVec(prometheus.CounterOpts{
	Namespace: metricsNamespace,
	Name:      "qa_upstream_conns_total",
	Help:      "QA only: connections used for upstream requests, by reused=true|false.",
}, []string{"reused"})

var qaUpstreamSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Namespace: metricsNamespace,
	Name:      "qa_upstream_seconds",
	Help:      "QA only: time from sending a request to the engine to its response headers (phase=headers) and to the end of its body (phase=body).",
	Buckets:   []float64{.001, .002, .004, .006, .008, .01, .015, .02, .03, .05, .075, .1, .15, .25, .5, 1},
}, []string{"phase"})

type qaTimedTransport struct{ next http.RoundTripper }

// qaDumped counts the upstream requests written to /tmp/qa-upstream-requests.txt.
var qaDumped atomic.Int64

// qaDump writes the first 20 upstream requests' headers (credentials redacted)
// and body sizes, so the exact request phoebe sends the engine can be replayed.
func qaDump(r *http.Request) {
	if qaDumped.Add(1) > 20 {
		return
	}
	c := r.Clone(r.Context())
	for k := range c.Header {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "auth") || strings.Contains(lk, "token") || strings.Contains(lk, "key") ||
			strings.Contains(lk, "cookie") || strings.Contains(lk, "secret") {
			c.Header[k] = []string{"[redacted]"}
		}
	}
	dump, err := httputil.DumpRequestOut(&http.Request{Method: c.Method, URL: c.URL, Header: c.Header,
		Host: c.Host, Proto: c.Proto, ProtoMajor: 1, ProtoMinor: 1}, false)
	f, ferr := os.OpenFile("/tmp/qa-upstream-requests.txt", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if ferr != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "---- content-length=%d transfer-encoding=%v body-type=%T dump-err=%v\n%s\n",
		r.ContentLength, r.TransferEncoding, r.Body, err, dump)
}

func (t qaTimedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	qaDump(r)
	start := time.Now()
	var getConn, gotConn, wrote time.Time
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { getConn = time.Now() },
		GotConn: func(info httptrace.GotConnInfo) {
			gotConn = time.Now()
			qaUpstreamConns.WithLabelValues(fmt.Sprint(info.Reused)).Inc()
		},
		WroteRequest: func(httptrace.WroteRequestInfo) { wrote = time.Now() },
		GotFirstResponseByte: func() {
			first := time.Now()
			if !getConn.IsZero() && !gotConn.IsZero() {
				qaUpstreamPhaseSeconds.WithLabelValues("conn_wait").Observe(gotConn.Sub(getConn).Seconds())
			}
			if !gotConn.IsZero() && !wrote.IsZero() {
				qaUpstreamPhaseSeconds.WithLabelValues("write").Observe(wrote.Sub(gotConn).Seconds())
				qaUpstreamPhaseSeconds.WithLabelValues("server").Observe(first.Sub(wrote).Seconds())
			}
		},
	}
	r = r.WithContext(httptrace.WithClientTrace(r.Context(), trace))
	resp, err := t.next.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	qaUpstreamSeconds.WithLabelValues("headers").Observe(time.Since(start).Seconds())
	resp.Body = &qaTimedBody{ReadCloser: resp.Body, start: start}
	return resp, nil
}

type qaTimedBody struct {
	io.ReadCloser
	start time.Time
	done  bool
}

func (b *qaTimedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF && !b.done {
		b.done = true
		qaUpstreamSeconds.WithLabelValues("body").Observe(time.Since(b.start).Seconds())
	}
	return n, err
}
