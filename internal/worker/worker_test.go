package worker

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	minWait, maxWait := now.Add(2*time.Second), now.Add(4*time.Second)
	if q.nextAttempt.Before(minWait) || q.nextAttempt.After(maxWait) {
		t.Fatalf("nextAttempt = %v, want in [%v, %v]", q.nextAttempt, minWait, maxWait)
	}
	if got := reg.DeliveriesFailed.Load(); got != 1 {
		t.Fatalf("DeliveriesFailed = %d, want 1", got)
	}
}

func TestProcessOneSignsPayload(t *testing.T) {
	const secret = "top-secret"
	now := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	payload := json.RawMessage(`{"event":"ping"}`)
	var gotSig, gotTS string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTS = r.Header.Get("X-Hookd-Timestamp")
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
		Now:                 func() time.Time { return now },
	})
	ok, err := w.ProcessOne(context.Background())
	if err != nil || !ok || !q.succeeded {
		t.Fatalf("ok=%v err=%v succeeded=%v", ok, err, q.succeeded)
	}

	wantTS := strconv.FormatInt(now.Unix(), 10)
	if gotTS != wantTS {
		t.Fatalf("X-Hookd-Timestamp = %q, want %q", gotTS, wantTS)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(wantTS))
	mac.Write([]byte("."))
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
	for range 50 {
		got := w.backoff(10)
		if got < 5*time.Second || got > 10*time.Second {
			t.Fatalf("backoff(10) = %v, want in [5s, 10s]", got)
		}
	}
}

func TestBackoffAppliesJitter(t *testing.T) {
	w := New(&fakeQueue{}, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		BaseBackoff: time.Second,
		MaxBackoff:  time.Minute,
	})
	seen := make(map[time.Duration]struct{})
	for range 50 {
		d := w.backoff(4) // raw delay = 8s -> [4s, 8s]
		if d < 4*time.Second || d > 8*time.Second {
			t.Fatalf("backoff(4) = %v, want in [4s, 8s]", d)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("expected jittered backoff to vary, got only %d distinct values", len(seen))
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

type concurrentQueue struct {
	mu      sync.Mutex
	pending []store.Delivery
	done    []string
}

func (q *concurrentQueue) ClaimNext(context.Context, time.Time, time.Duration) (store.Delivery, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) == 0 {
		return store.Delivery{}, false, nil
	}
	d := q.pending[0]
	q.pending = q.pending[1:]
	return d, true, nil
}

func (q *concurrentQueue) MarkSucceeded(_ context.Context, d store.Delivery, _ int, _ time.Duration, _ time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.done = append(q.done, d.ID)
	return nil
}

func (q *concurrentQueue) MarkRetryOrFailed(_ context.Context, _ store.Delivery, _ *int, _ string, _ time.Duration, _ time.Time, _ time.Time) error {
	return nil
}

func TestRunConcurrentDelivery(t *testing.T) {
	const total = 4
	var inFlight, maxInFlight atomic.Int32
	allArrived := make(chan struct{})
	var arrived atomic.Int32

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if arrived.Add(1) == total {
			close(allArrived)
		}
		select {
		case <-allArrived:
		case <-time.After(2 * time.Second):
		}
		inFlight.Add(-1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	pending := make([]store.Delivery, total)
	for i := range total {
		pending[i] = store.Delivery{
			ID:          fmt.Sprintf("deliv-%d", i),
			TargetURL:   target.URL,
			Payload:     json.RawMessage(`{"ok":true}`),
			Attempts:    1,
			MaxAttempts: 3,
		}
	}
	q := &concurrentQueue{pending: pending}
	reg := metrics.New()
	w := New(q, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{
		Concurrency:         total,
		PollInterval:        10 * time.Millisecond,
		AllowPrivateTargets: true,
		Metrics:             reg,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()

	select {
	case <-allArrived:
	case <-time.After(3 * time.Second):
		cancel()
		<-done
		t.Fatalf("timed out waiting for %d concurrent deliveries (maxInFlight=%d)", total, maxInFlight.Load())
	}

	// Let the workers persist MarkSucceeded for all in-flight requests before cancelling.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		q.mu.Lock()
		completed := len(q.done)
		q.mu.Unlock()
		if completed == total {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	<-done

	if maxInFlight.Load() != total {
		t.Fatalf("maxInFlight = %d, want %d", maxInFlight.Load(), total)
	}
	q.mu.Lock()
	completed := len(q.done)
	q.mu.Unlock()
	if completed != total {
		t.Fatalf("completed deliveries = %d, want %d", completed, total)
	}
	if got := reg.DeliveriesSucceeded.Load(); got != total {
		t.Fatalf("DeliveriesSucceeded = %d, want %d", got, total)
	}
}
