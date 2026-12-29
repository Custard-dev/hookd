package metrics

import (
	"fmt"
	"io"
	"sync/atomic"
)

type Registry struct {
	DeliveriesEnqueued  atomic.Uint64
	DeliveriesSucceeded atomic.Uint64
	DeliveriesFailed    atomic.Uint64
	DeliveriesRetried   atomic.Uint64
	HTTPRequests        atomic.Uint64
	HTTPUnauthorized    atomic.Uint64
}

func New() *Registry {
	return &Registry{}
}

func (r *Registry) WritePrometheus(w io.Writer) {
	writeCounter(w, "hookd_deliveries_enqueued_total", "Total number of new deliveries enqueued.", r.DeliveriesEnqueued.Load())
	writeCounter(w, "hookd_deliveries_succeeded_total", "Total number of successful delivery attempts.", r.DeliveriesSucceeded.Load())
	writeCounter(w, "hookd_deliveries_failed_total", "Total number of failed delivery attempts.", r.DeliveriesFailed.Load())
	writeCounter(w, "hookd_deliveries_retried_total", "Total number of manual retries requested.", r.DeliveriesRetried.Load())
	writeCounter(w, "hookd_http_requests_total", "Total number of HTTP requests received.", r.HTTPRequests.Load())
	writeCounter(w, "hookd_http_unauthorized_total", "Total number of unauthorized HTTP requests.", r.HTTPUnauthorized.Load())
}

func writeCounter(w io.Writer, name, help string, value uint64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, value)
}
