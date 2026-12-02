package proxy

// QA ONLY (issue 66, never merge): how long phoebe waits on the engine, to
// split phoebe's request time into the upstream call and everything around it.

import (
	"io"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var qaUpstreamSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Namespace: metricsNamespace,
	Name:      "qa_upstream_seconds",
	Help:      "QA only: time from sending a request to the engine to its response headers (phase=headers) and to the end of its body (phase=body).",
	Buckets:   []float64{.001, .002, .004, .006, .008, .01, .015, .02, .03, .05, .075, .1, .15, .25, .5, 1},
}, []string{"phase"})

type qaTimedTransport struct{ next http.RoundTripper }

func (t qaTimedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	start := time.Now()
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
