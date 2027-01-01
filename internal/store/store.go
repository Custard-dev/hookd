package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	StatusPending   = "pending"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
)

var (
	ErrNotFound     = errors.New("delivery not found")
	ErrNotRetryable = errors.New("delivery is not in failed status")
)

type Delivery struct {
	ID             string          `json:"id"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	TargetURL      string          `json:"target_url"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	LastStatusCode *int            `json:"last_status_code,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type Attempt struct {
	ID          int64     `json:"id"`
	DeliveryID  string    `json:"delivery_id"`
	Attempt     int       `json:"attempt"`
	StatusCode  *int      `json:"status_code,omitempty"`
	Error       *string   `json:"error,omitempty"`
	DurationMs  int64     `json:"duration_ms"`
	AttemptedAt time.Time `json:"attempted_at"`
}

type EnqueueInput struct {
	TargetURL      string
	Payload        json.RawMessage
	IdempotencyKey string
	MaxAttempts    int
}

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

const migrateLockID int64 = 0x686f6f6b64 // "hookd"

func (s *Store) Migrate(ctx context.Context, fsys fs.FS) error {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return fmt.Errorf("list migrations: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migration tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrateLockID); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	for _, name := range names {
		var applied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&applied); err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if applied {
			continue
		}
		sqlBytes, err := fs.ReadFile(fsys, name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			return fmt.Errorf("record migration %s: %w", name, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migrations: %w", err)
	}
	return nil
}

func (s *Store) Enqueue(ctx context.Context, in EnqueueInput) (Delivery, bool, error) {
	id, err := newID()
	if err != nil {
		return Delivery{}, false, err
	}
	maxAttempts := in.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	var idemKey *string
	if in.IdempotencyKey != "" {
		k := in.IdempotencyKey
		idemKey = &k
	}

	d, err := scanDelivery(s.pool.QueryRow(ctx, `
		INSERT INTO deliveries (id, idempotency_key, target_url, payload, max_attempts)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, idempotency_key, target_url, payload, status, attempts, max_attempts,
		          next_attempt_at, last_status_code, last_error, created_at, updated_at
	`, id, idemKey, in.TargetURL, in.Payload, maxAttempts))
	if err == nil {
		return d, true, nil
	}

	var pgErr *pgconn.PgError
	if idemKey != nil && errors.As(err, &pgErr) && pgErr.Code == "23505" {
		existing, getErr := s.GetByIdempotencyKey(ctx, *idemKey)
		if getErr != nil {
			return Delivery{}, false, getErr
		}
		return existing, false, nil
	}
	return Delivery{}, false, err
}

func (s *Store) Get(ctx context.Context, id string) (Delivery, error) {
	d, err := scanDelivery(s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, target_url, payload, status, attempts, max_attempts,
		       next_attempt_at, last_status_code, last_error, created_at, updated_at
		FROM deliveries
		WHERE id = $1
	`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNotFound
	}
	return d, err
}

func (s *Store) GetByIdempotencyKey(ctx context.Context, key string) (Delivery, error) {
	d, err := scanDelivery(s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, target_url, payload, status, attempts, max_attempts,
		       next_attempt_at, last_status_code, last_error, created_at, updated_at
		FROM deliveries
		WHERE idempotency_key = $1
	`, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNotFound
	}
	return d, err
}

func (s *Store) List(ctx context.Context, status string, limit int) ([]Delivery, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}

	var rows pgx.Rows
	var err error
	if status != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT id, idempotency_key, target_url, payload, status, attempts, max_attempts,
			       next_attempt_at, last_status_code, last_error, created_at, updated_at
			FROM deliveries
			WHERE status = $1
			ORDER BY created_at DESC
			LIMIT $2
		`, status, limit)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT id, idempotency_key, target_url, payload, status, attempts, max_attempts,
			       next_attempt_at, last_status_code, last_error, created_at, updated_at
			FROM deliveries
			ORDER BY created_at DESC
			LIMIT $1
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Delivery, 0)
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ClaimNext reserves one due pending delivery for processing using SKIP LOCKED
// so multiple workers can poll concurrently without duplicating work.
func (s *Store) ClaimNext(ctx context.Context, now time.Time, lease time.Duration) (Delivery, bool, error) {
	nextLease := now.Add(lease)
	d, err := scanDelivery(s.pool.QueryRow(ctx, `
		WITH next AS (
			SELECT id
			FROM deliveries
			WHERE status = 'pending' AND next_attempt_at <= $1
			ORDER BY next_attempt_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE deliveries d
		SET attempts = d.attempts + 1,
		    next_attempt_at = $2,
		    updated_at = $1
		FROM next
		WHERE d.id = next.id
		RETURNING d.id, d.idempotency_key, d.target_url, d.payload, d.status, d.attempts, d.max_attempts,
		          d.next_attempt_at, d.last_status_code, d.last_error, d.created_at, d.updated_at
	`, now, nextLease))
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, false, nil
	}
	if err != nil {
		return Delivery{}, false, err
	}
	return d, true, nil
}

func (s *Store) Retry(ctx context.Context, id string, now time.Time) (Delivery, error) {
	d, err := scanDelivery(s.pool.QueryRow(ctx, `
		UPDATE deliveries
		SET status = 'pending',
		    attempts = 0,
		    next_attempt_at = $2,
		    updated_at = $2
		WHERE id = $1 AND status = 'failed'
		RETURNING id, idempotency_key, target_url, payload, status, attempts, max_attempts,
		          next_attempt_at, last_status_code, last_error, created_at, updated_at
	`, id, now))
	if err == nil {
		return d, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, err
	}
	if _, getErr := s.Get(ctx, id); getErr != nil {
		return Delivery{}, getErr
	}
	return Delivery{}, ErrNotRetryable
}

func (s *Store) MarkSucceeded(ctx context.Context, d Delivery, statusCode int, duration time.Duration, now time.Time) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = 'succeeded',
		    last_status_code = $2,
		    last_error = NULL,
		    updated_at = $3
		WHERE id = $1
	`, d.ID, statusCode, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms, attempted_at)
		VALUES ($1, $2, $3, NULL, $4, $5)
	`, d.ID, d.Attempts, statusCode, duration.Milliseconds(), now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) MarkRetryOrFailed(ctx context.Context, d Delivery, statusCode *int, errMsg string, duration time.Duration, nextAttempt time.Time, now time.Time) error {
	status := StatusPending
	if d.Attempts >= d.MaxAttempts {
		status = StatusFailed
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = $2,
		    last_status_code = $3,
		    last_error = $4,
		    next_attempt_at = $5,
		    updated_at = $6
		WHERE id = $1
	`, d.ID, status, statusCode, errMsg, nextAttempt, now); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms, attempted_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, d.ID, d.Attempts, statusCode, errMsg, duration.Milliseconds(), now); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) ListAttempts(ctx context.Context, deliveryID string) ([]Attempt, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM deliveries WHERE id = $1)`, deliveryID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, delivery_id, attempt, status_code, error, duration_ms, attempted_at
		FROM delivery_attempts
		WHERE delivery_id = $1
		ORDER BY id ASC
	`, deliveryID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Attempt, 0)
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.ID, &a.DeliveryID, &a.Attempt, &a.StatusCode, &a.Error, &a.DurationMs, &a.AttemptedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func scanDelivery(row pgx.Row) (Delivery, error) {
	var d Delivery
	err := row.Scan(
		&d.ID,
		&d.IdempotencyKey,
		&d.TargetURL,
		&d.Payload,
		&d.Status,
		&d.Attempts,
		&d.MaxAttempts,
		&d.NextAttemptAt,
		&d.LastStatusCode,
		&d.LastError,
		&d.CreatedAt,
		&d.UpdatedAt,
	)
	return d, err
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
