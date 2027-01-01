package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Custard-dev/hookd/internal/metrics"
	"github.com/Custard-dev/hookd/internal/store"
)

type fakeRepo struct {
	pingErr  error
	seq      int
	items    map[string]store.Delivery
	attempts map[string][]store.Attempt
	byKey    map[string]string
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		items:    make(map[string]store.Delivery),
		attempts: make(map[string][]store.Attempt),
		byKey:    make(map[string]string),
	}
}

func (f *fakeRepo) Ping(context.Context) error { return f.pingErr }

func (f *fakeRepo) Enqueue(_ context.Context, in store.EnqueueInput) (store.Delivery, bool, error) {
	if in.IdempotencyKey != "" {
		if id, ok := f.byKey[in.IdempotencyKey]; ok {
			return f.items[id], false, nil
		}
	}
	f.seq++
	id := fmt.Sprintf("id-%d", f.seq)
	maxAttempts := in.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	d := store.Delivery{
		ID:          id,
		TargetURL:   in.TargetURL,
		Payload:     in.Payload,
		Status:      store.StatusPending,
		MaxAttempts: maxAttempts,
	}
	f.items[id] = d
	if in.IdempotencyKey != "" {
		f.byKey[in.IdempotencyKey] = id
	}
	return d, true, nil
}

func (f *fakeRepo) Get(_ context.Context, id string) (store.Delivery, error) {
	d, ok := f.items[id]
	if !ok {
		return store.Delivery{}, store.ErrNotFound
	}
	return d, nil
}

func (f *fakeRepo) List(_ context.Context, status string, _ int) ([]store.Delivery, error) {
	out := make([]store.Delivery, 0, len(f.items))
	for _, d := range f.items {
		if status == "" || d.Status == status {
			out = append(out, d)
		}
	}
	return out, nil
}

func (f *fakeRepo) ListAttempts(_ context.Context, deliveryID string) ([]store.Attempt, error) {
	if _, ok := f.items[deliveryID]; !ok {
		return nil, store.ErrNotFound
	}
	if list, ok := f.attempts[deliveryID]; ok {
		return list, nil
	}
	return []store.Attempt{}, nil
}

func (f *fakeRepo) Retry(_ context.Context, id string, now time.Time) (store.Delivery, error) {
	d, ok := f.items[id]
	if !ok {
		return store.Delivery{}, store.ErrNotFound
	}
	if d.Status != store.StatusFailed {
		return store.Delivery{}, store.ErrNotRetryable
	}
	d.Status = store.StatusPending
	d.Attempts = 0
	d.NextAttemptAt = now
	d.UpdatedAt = now
	f.items[id] = d
	return d, nil
}

func newTestServer(repo Repository) *Server {
	s := New(repo, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.AllowPrivateTargets(true)
	return s
}

func TestCreateAndIdempotency(t *testing.T) {
	srv := newTestServer(newFakeRepo())

	body := `{"target_url":"https://example.com/hook","payload":{"event":"order.created"}}`
	req := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(body))
	req.Header.Set("Idempotency-Key", "evt-1")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("first POST status = %d, want 202: %s", rec.Code, rec.Body.String())
	}

	req2 := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(body))
	req2.Header.Set("Idempotency-Key", "evt-1")
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("duplicate POST status = %d, want 200: %s", rec2.Code, rec2.Body.String())
	}
}

func TestCreateValidationErrors(t *testing.T) {
	srv := newTestServer(newFakeRepo())

	for _, body := range []string{
		`{`,
		`{"target_url":"ftp://example.com","payload":{}}`,
		`{"target_url":"https://example.com","payload":{},"extra":true}`,
		`{"target_url":"https://example.com","payload":{},"max_attempts":99}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body %s: status = %d, want 400", body, rec.Code)
		}
	}
}

func TestGetAndList(t *testing.T) {
	repo := newFakeRepo()
	_, _, _ = repo.Enqueue(context.Background(), store.EnqueueInput{
		TargetURL: "https://example.com/hook",
		Payload:   json.RawMessage(`{"ok":true}`),
	})
	srv := newTestServer(repo)

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/deliveries/missing", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing status = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/deliveries?status=pending", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/deliveries?status=bogus", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid status filter = %d, want 400", rec.Code)
	}
}

func TestRetryDelivery(t *testing.T) {
	repo := newFakeRepo()
	d, _, _ := repo.Enqueue(context.Background(), store.EnqueueInput{
		TargetURL: "https://example.com/hook",
		Payload:   json.RawMessage(`{"ok":true}`),
	})
	srv := newTestServer(repo)

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deliveries/missing/retry", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing retry status = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deliveries/"+d.ID+"/retry", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("pending retry status = %d, want 409", rec.Code)
	}

	code := 502
	errMsg := "target returned HTTP 502"
	d.Status = store.StatusFailed
	d.Attempts = 5
	d.LastStatusCode = &code
	d.LastError = &errMsg
	repo.items[d.ID] = d

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deliveries/"+d.ID+"/retry", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("failed retry status = %d, want 202: %s", rec.Code, rec.Body.String())
	}

	var got store.Delivery
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode retry response: %v", err)
	}
	if got.Status != store.StatusPending || got.Attempts != 0 {
		t.Fatalf("unexpected retried delivery: %+v", got)
	}
	if got.LastError == nil || *got.LastError != errMsg || got.LastStatusCode == nil || *got.LastStatusCode != code {
		t.Fatalf("retry should keep previous failure details: %+v", got)
	}
}

func TestCreateBlocksPrivateTargetsByDefault(t *testing.T) {
	srv := New(newFakeRepo(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	for _, target := range []string{
		"http://127.0.0.1:8080/hook",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::1]:8080/hook",
	} {
		body := fmt.Sprintf(`{"target_url":%q,"payload":{"event":"ping"}}`, target)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("target %s: status = %d, want 400", target, rec.Code)
		}
	}

	body := `{"target_url":"https://93.184.216.34/hook","payload":{"event":"ping"}}`
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(body)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("public IP status = %d, want 202: %s", rec.Code, rec.Body.String())
	}
}

func TestAPIKeyAuth(t *testing.T) {
	repo := newFakeRepo()
	srv := newTestServer(repo)
	srv.SetAPIKey("test-secret")

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz without auth = %d, want 200", rec.Code)
	}

	for _, auth := range []string{"", "Bearer wrong", "Basic dGVzdDpzZWNyZXQ="} {
		req := httptest.NewRequest(http.MethodGet, "/deliveries", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("auth %q: status = %d, want 401", auth, rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
			t.Errorf("auth %q: WWW-Authenticate = %q, want Bearer", auth, got)
		}
	}

	req := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(`{"target_url":"https://example.com/hook","payload":{"ok":true}}`))
	req.Header.Set("Authorization", "Bearer test-secret")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("valid bearer POST status = %d, want 202: %s", rec.Code, rec.Body.String())
	}
}

func TestMetricsEndpoint(t *testing.T) {
	reg := metrics.New()
	srv := newTestServer(newFakeRepo())
	srv.SetMetrics(reg)
	srv.SetAPIKey("test-secret")

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("metrics without auth = %d, want 401", rec.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(`{"target_url":"https://example.com/hook","payload":{"ok":true}}`))
	req.Header.Set("Authorization", "Bearer test-secret")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer test-secret")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"hookd_deliveries_enqueued_total 1",
		"hookd_http_requests_total 3",
		"hookd_http_unauthorized_total 1",
	} {
		if !bytes.Contains([]byte(body), []byte(want)) {
			t.Errorf("metrics body missing %q:\n%s", want, body)
		}
	}
}

func TestListAttempts(t *testing.T) {
	type attemptsResponse struct {
		Attempts []store.Attempt `json:"attempts"`
	}

	repo := newFakeRepo()
	srv := newTestServer(repo)

	req := httptest.NewRequest(http.MethodPost, "/deliveries", bytes.NewBufferString(`{"target_url":"https://example.com/hook","payload":{"ok":true}}`))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202: %s", rec.Code, rec.Body.String())
	}
	var created store.Delivery
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created: %v", err)
	}

	req = httptest.NewRequest(http.MethodGet, "/deliveries/"+created.ID+"/attempts", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty attempts status = %d, want 200", rec.Code)
	}
	var emptyResp attemptsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &emptyResp); err != nil {
		t.Fatalf("unmarshal empty attempts: %v", err)
	}
	if emptyResp.Attempts == nil || len(emptyResp.Attempts) != 0 {
		t.Fatalf("attempts = %#v, want empty non-nil slice", emptyResp.Attempts)
	}

	code := 502
	errMsg := "target returned HTTP 502"
	repo.attempts[created.ID] = []store.Attempt{
		{ID: 1, DeliveryID: created.ID, Attempt: 1, StatusCode: &code, Error: &errMsg, DurationMs: 42},
	}
	req = httptest.NewRequest(http.MethodGet, "/deliveries/"+created.ID+"/attempts", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("attempts status = %d, want 200", rec.Code)
	}
	var resp attemptsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal attempts: %v", err)
	}
	if len(resp.Attempts) != 1 || resp.Attempts[0].DurationMs != 42 || resp.Attempts[0].StatusCode == nil || *resp.Attempts[0].StatusCode != 502 {
		t.Fatalf("unexpected attempts: %+v", resp.Attempts)
	}

	req = httptest.NewRequest(http.MethodGet, "/deliveries/missing/attempts", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing attempts status = %d, want 404", rec.Code)
	}
}
