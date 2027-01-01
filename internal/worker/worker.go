package worker

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Custard-dev/hookd/internal/metrics"
	"github.com/Custard-dev/hookd/internal/netguard"
	"github.com/Custard-dev/hookd/internal/store"
)

type Queue interface {
	ClaimNext(ctx context.Context, now time.Time, lease time.Duration) (store.Delivery, bool, error)
	MarkSucceeded(ctx context.Context, d store.Delivery, statusCode int, duration time.Duration, now time.Time) error
	MarkRetryOrFailed(ctx context.Context, d store.Delivery, statusCode *int, errMsg string, duration time.Duration, nextAttempt time.Time, now time.Time) error
}

type Config struct {
	Concurrency         int
	PollInterval        time.Duration
	Lease               time.Duration
	BaseBackoff         time.Duration
	MaxBackoff          time.Duration
	SigningSecret       string
	AllowPrivateTargets bool
	HTTPClient          *http.Client
	Now                 func() time.Time
	Metrics             *metrics.Registry
}

type Worker struct {
	queue  Queue
	logger *slog.Logger
	cfg    Config
}

func New(queue Queue, logger *slog.Logger, cfg Config) *Worker {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.Lease <= 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Minute
	}
	if cfg.HTTPClient == nil {
		if cfg.AllowPrivateTargets {
			cfg.HTTPClient = &http.Client{Timeout: 10 * time.Second}
		} else {
			cfg.HTTPClient = netguard.NewSafeHTTPClient(10 * time.Second)
		}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Worker{queue: queue, logger: logger, cfg: cfg}
}

func (w *Worker) Run(ctx context.Context) {
	if w.cfg.Concurrency == 1 {
		w.runLoop(ctx)
		return
	}
	var wg sync.WaitGroup
	for range w.cfg.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runLoop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) runLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		processed, err := w.ProcessOne(ctx)
		if err != nil && ctx.Err() == nil {
			w.logger.Error("worker iteration failed", "err", err)
		}
		if ctx.Err() != nil {
			return
		}
		if processed {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) ProcessOne(ctx context.Context) (bool, error) {
	now := w.cfg.Now().UTC()
	d, ok, err := w.queue.ClaimNext(ctx, now, w.cfg.Lease)
	if err != nil || !ok {
		return false, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.TargetURL, bytes.NewReader(d.Payload))
	if err != nil {
		if w.cfg.Metrics != nil {
			w.cfg.Metrics.DeliveriesFailed.Add(1)
		}
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return true, w.queue.MarkRetryOrFailed(dbCtx, d, nil, err.Error(), 0, now.Add(w.backoff(d.Attempts)), now)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Hookd-Delivery-ID", d.ID)
	startedAt := w.cfg.Now().UTC()
	if w.cfg.SigningSecret != "" {
		ts := strconv.FormatInt(startedAt.Unix(), 10)
		req.Header.Set("X-Hookd-Timestamp", ts)
		req.Header.Set("X-Hookd-Signature", signPayload(w.cfg.SigningSecret, ts, d.Payload))
	}

	resp, err := w.cfg.HTTPClient.Do(req)
	if err != nil {
		finishedAt := w.cfg.Now().UTC()
		duration := finishedAt.Sub(startedAt)
		if w.cfg.Metrics != nil {
			w.cfg.Metrics.DeliveriesFailed.Add(1)
		}
		w.logger.Warn("delivery failed", "id", d.ID, "attempt", d.Attempts, "err", err)
		dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return true, w.queue.MarkRetryOrFailed(dbCtx, d, nil, err.Error(), duration, finishedAt.Add(w.backoff(d.Attempts)), finishedAt)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	finishedAt := w.cfg.Now().UTC()
	duration := finishedAt.Sub(startedAt)
	dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if w.cfg.Metrics != nil {
			w.cfg.Metrics.DeliveriesSucceeded.Add(1)
		}
		w.logger.Info("delivery succeeded", "id", d.ID, "status", resp.StatusCode, "attempt", d.Attempts)
		return true, w.queue.MarkSucceeded(dbCtx, d, resp.StatusCode, duration, finishedAt)
	}

	if w.cfg.Metrics != nil {
		w.cfg.Metrics.DeliveriesFailed.Add(1)
	}
	code := resp.StatusCode
	errMsg := fmt.Sprintf("target returned HTTP %d", code)
	w.logger.Warn("delivery non-2xx", "id", d.ID, "status", code, "attempt", d.Attempts)
	return true, w.queue.MarkRetryOrFailed(dbCtx, d, &code, errMsg, duration, finishedAt.Add(w.backoff(d.Attempts)), finishedAt)
}

func signPayload(secret, timestamp string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func equalJitter(delay time.Duration) time.Duration {
	if delay <= 1 {
		return delay
	}
	half := delay / 2
	return half + time.Duration(rand.Int64N(int64(delay-half)+1))
}

func (w *Worker) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := w.cfg.BaseBackoff
	for range attempt - 1 {
		if delay >= w.cfg.MaxBackoff/2 {
			delay = w.cfg.MaxBackoff
			break
		}
		delay *= 2
	}
	if delay > w.cfg.MaxBackoff {
		delay = w.cfg.MaxBackoff
	}
	return equalJitter(delay)
}
