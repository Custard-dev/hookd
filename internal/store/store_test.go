package store

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	ctx := context.Background()
	st, err := Open(ctx, dbURL)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(st.Close)

	migration := filepath.Join("..", "..", "migrations", "001_create_deliveries.sql")
	if err := st.Migrate(ctx, migration); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := st.pool.Exec(ctx, "TRUNCATE TABLE deliveries"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return st
}

func TestStoreLifecycleAndIdempotency(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	first, created, err := st.Enqueue(ctx, EnqueueInput{
		TargetURL:      "https://example.com/webhook",
		Payload:        json.RawMessage(`{"event":"ping"}`),
		IdempotencyKey: "key-1",
		MaxAttempts:    2,
	})
	if err != nil || !created {
		t.Fatalf("first enqueue: created=%v err=%v", created, err)
	}

	dup, created, err := st.Enqueue(ctx, EnqueueInput{
		TargetURL:      "https://example.com/webhook",
		Payload:        json.RawMessage(`{"event":"ping"}`),
		IdempotencyKey: "key-1",
		MaxAttempts:    2,
	})
	if err != nil || created || dup.ID != first.ID {
		t.Fatalf("dup enqueue: created=%v id=%s want=%s err=%v", created, dup.ID, first.ID, err)
	}

	now := time.Now().UTC().Add(time.Second)
	claimed, ok, err := st.ClaimNext(ctx, now, 30*time.Second)
	if err != nil || !ok || claimed.ID != first.ID || claimed.Attempts != 1 {
		t.Fatalf("claim 1: ok=%v id=%s attempts=%d err=%v", ok, claimed.ID, claimed.Attempts, err)
	}

	// Leased row must not be claimed again before lease expiry.
	if _, ok, err := st.ClaimNext(ctx, now, 30*time.Second); err != nil || ok {
		t.Fatalf("second claim while leased: ok=%v err=%v", ok, err)
	}

	code := 502
	if err := st.MarkRetryOrFailed(ctx, claimed, &code, "bad gateway", now, now); err != nil {
		t.Fatalf("mark retry: %v", err)
	}

	claimed2, ok, err := st.ClaimNext(ctx, now, 30*time.Second)
	if err != nil || !ok || claimed2.Attempts != 2 {
		t.Fatalf("claim 2: ok=%v attempts=%d err=%v", ok, claimed2.Attempts, err)
	}

	if err := st.MarkRetryOrFailed(ctx, claimed2, &code, "bad gateway", now, now); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	got, err := st.Get(ctx, first.ID)
	if err != nil || got.Status != StatusFailed {
		t.Fatalf("final status = %q err=%v, want failed", got.Status, err)
	}
}
