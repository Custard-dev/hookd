package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Custard-dev/hookd/internal/metrics"
	"github.com/Custard-dev/hookd/internal/store"
)

type fakeQueue struct {
	next        *store.Delivery
	succeeded   bool
	retried     bool
	lastCode    *int
	lastErr     string
	lastDur     time.Duration
	nextAttempt time.Time
	dbDeadline  time.Time
}

func (q *fakeQueue) ClaimNext(context.Context, time.Time, time.Duration) (store.Delivery, bool, error) {
	if q.next == nil {
		return store.Delivery{}, false, nil
	}
	d := *q.next
	q.next = nil
	return d, true, nil
}

func (q *fakeQueue) MarkSucceeded(ctx context.Context, _ store.Delivery, code int, dur time.Duration, _ time.Time) error {
	q.succeeded = true
	q.lastCode = &code
	q.lastDur = dur
	q.dbDeadline, _ = ctx.Deadline()
	return nil
}

func (q *fakeQueue) MarkRetryOrFailed(_ context.Context, _ store.Delivery, code *int, errMsg string, dur time.Duration, next time.Time, _ time.Time) error {
	q.retried = true
	q.lastCode = code
	q.lastErr = errMsg
	q.lastDur = dur
	q.nextAttempt = next
	return nil
}

func TestProcessOneSuccess(t *testing.T) {
	var gotHeader string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Get("X-Hookd-Delivery-ID")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	q := &fakeQueue{
		next: &store.Delivery{
			ID:          "deliv-1",
			TargetURL:   target.URL,
			Payload:     json.RawMessage(`{"a":1}`),
			Attempts:    1,
			MaxAttempts: 3,
		},
	}
	reg := metrics.New()
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{AllowPrivateTargets: true, Metrics: reg})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.succeeded {
		t.Fatalf("ok=%v err=%v succeeded=%v", ok, err, q.succeeded)
	}
	if gotHeader != "deliv-1" {
		t.Fatalf("X-Hookd-Delivery-ID = %q, want deliv-1", gotHeader)
	}
	if got := reg.DeliveriesSucceeded.Load(); got != 1 {
		t.Fatalf("DeliveriesSucceeded = %d, want 1", got)
	}
}

func TestProcessOneRetryAndBackoff(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer target.Close()

	now := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	q := &fakeQueue{
		next: &store.Delivery{
			ID:          "deliv-2",
			TargetURL:   target.URL,
			Payload:     json.RawMessage(`{"a":2}`),
			Attempts:    3,
			MaxAttempts: 5,
		},
	}
	reg := metrics.New()
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		BaseBackoff:         time.Second,
		MaxBackoff:          time.Minute,
		AllowPrivateTargets: true,
		Metrics:             reg,
		Now:                 func() time.Time { return now },
	})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.retried {
		t.Fatalf("ok=%v err=%v retried=%v", ok, err, q.retried)
	}
	if q.lastCode == nil || *q.lastCode != http.StatusInternalServerError {
		t.Fatalf("lastCode = %v, want 500", q.lastCode)
	}
	if want := now.Add(4 * time.Second); !q.nextAttempt.Equal(want) {
		t.Fatalf("nextAttempt = %v, want %v", q.nextAttempt, want)
	}
	if got := reg.DeliveriesFailed.Load(); got != 1 {
		t.Fatalf("DeliveriesFailed = %d, want 1", got)
	}
}

func TestProcessOneSignsPayload(t *testing.T) {
	const secret = "top-secret"
	payload := json.RawMessage(`{"event":"ping"}`)
	var gotSig string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Hookd-Signature")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	q := &fakeQueue{
		next: &store.Delivery{
			ID:          "deliv-sig",
			TargetURL:   target.URL,
			Payload:     payload,
			Attempts:    1,
			MaxAttempts: 3,
		},
	}
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		SigningSecret:       secret,
		AllowPrivateTargets: true,
	})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.succeeded {
		t.Fatalf("ok=%v err=%v succeeded=%v", ok, err, q.succeeded)
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSig != want {
		t.Fatalf("X-Hookd-Signature = %q, want %q", gotSig, want)
	}
}

func TestBackoffCapsAtMax(t *testing.T) {
	w := New(&fakeQueue{}, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		BaseBackoff: time.Second,
		MaxBackoff:  10 * time.Second,
	})
	if got := w.backoff(10); got != 10*time.Second {
		t.Fatalf("backoff(10) = %v, want 10s", got)
	}
}

func TestProcessOneBlocksLoopbackByDefault(t *testing.T) {
	called := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	q := &fakeQueue{
		next: &store.Delivery{
			ID:          "deliv-ssrf",
			TargetURL:   target.URL,
			Payload:     json.RawMessage(`{"a":1}`),
			Attempts:    1,
			MaxAttempts: 3,
		},
	}
	reg := metrics.New()
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{Metrics: reg})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.retried || called {
		t.Fatalf("ok=%v err=%v retried=%v called=%v", ok, err, q.retried, called)
	}
	if !strings.Contains(q.lastErr, "disallowed IP") {
		t.Fatalf("lastErr = %q, want disallowed IP error", q.lastErr)
	}
	if got := reg.DeliveriesFailed.Load(); got != 1 {
		t.Fatalf("DeliveriesFailed = %d, want 1", got)
	}
}

func TestDBTimeoutStartsBeforeDBWrite(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		time.Sleep(150 * time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))
	defer target.Close()

	q := &fakeQueue{
		next: &store.Delivery{
			ID:          "deliv-slow-body",
			TargetURL:   target.URL,
			Payload:     json.RawMessage(`{"a":1}`),
			Attempts:    1,
			MaxAttempts: 3,
		},
	}
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{AllowPrivateTargets: true})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.succeeded {
		t.Fatalf("ok=%v err=%v succeeded=%v", ok, err, q.succeeded)
	}
	if rem := time.Until(q.dbDeadline); rem < 4900*time.Millisecond {
		t.Fatalf("dbCtx remaining = %v, want close to 5s after reading body", rem)
	}
	if q.lastDur < 100*time.Millisecond {
		t.Fatalf("attempt duration = %v, want >= 100ms", q.lastDur)
	}
}
