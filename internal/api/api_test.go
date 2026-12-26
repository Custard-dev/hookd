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

	"github.com/Custard-dev/hookd/internal/store"
)

type fakeRepo struct {
	pingErr error
	seq     int
	items   map[string]store.Delivery
	byKey   map[string]string
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		items: make(map[string]store.Delivery),
		byKey: make(map[string]string),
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

func newTestServer(repo Repository) *Server {
	return New(repo, slog.New(slog.NewTextHandler(io.Discard, nil)))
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
