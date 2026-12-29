package metrics

import (
	"bytes"
	"strings"
	"testing"
)

func TestWritePrometheus(t *testing.T) {
	r := New()
	r.DeliveriesEnqueued.Add(3)
	r.DeliveriesSucceeded.Add(2)
	r.DeliveriesFailed.Add(1)
	r.DeliveriesRetried.Add(1)
	r.HTTPRequests.Add(5)
	r.HTTPUnauthorized.Add(2)

	var buf bytes.Buffer
	r.WritePrometheus(&buf)
	out := buf.String()

	for _, want := range []string{
		"# TYPE hookd_deliveries_enqueued_total counter",
		"hookd_deliveries_enqueued_total 3",
		"hookd_deliveries_succeeded_total 2",
		"hookd_deliveries_failed_total 1",
		"hookd_deliveries_retried_total 1",
		"hookd_http_requests_total 5",
		"hookd_http_unauthorized_total 2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output missing %q:\n%s", want, out)
		}
	}
}
