package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Custard-dev/hookd/migrations"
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

	if err := st.Migrate(ctx, migrations.Files); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := st.pool.Exec(ctx, "TRUNCATE TABLE deliveries"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return st
}

func TestMigrateRecordsVersionsAndIsIdempotent(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	if err := st.Migrate(ctx, migrations.Files); err != nil {
		t.Fatalf("second migrate: %v", err)
	}

	var count int
	if err := st.pool.QueryRow(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = '001_create_deliveries.sql'`).Scan(&count); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("schema_migrations count = %d, want 1", count)
	}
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

	retried, err := st.Retry(ctx, first.ID, now)
	if err != nil {
		t.Fatalf("retry failed delivery: %v", err)
	}
	if retried.Status != StatusPending || retried.Attempts != 0 {
		t.Fatalf("unexpected retried delivery: %+v", retried)
	}
	if retried.LastStatusCode == nil || *retried.LastStatusCode != code || retried.LastError == nil || *retried.LastError != "bad gateway" {
		t.Fatalf("retry should keep previous failure details: %+v", retried)
	}
	if _, err := st.Retry(ctx, first.ID, now); !errors.Is(err, ErrNotRetryable) {
		t.Fatalf("retry pending delivery err = %v, want ErrNotRetryable", err)
	}
	if _, err := st.Retry(ctx, "missing", now); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retry missing delivery err = %v, want ErrNotFound", err)
	}
}
