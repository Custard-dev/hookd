package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/Custard-dev/hookd/internal/api"
	"github.com/Custard-dev/hookd/internal/metrics"
	"github.com/Custard-dev/hookd/internal/store"
	"github.com/Custard-dev/hookd/internal/worker"
	"github.com/Custard-dev/hookd/migrations"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("hookd stopped with error", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	addr := envOr("ADDR", ":8080")
	dbURL := envOr("DATABASE_URL", "postgres://hookd:hookd@localhost:5432/hookd?sslmode=disable")
	allowPrivate := os.Getenv("ALLOW_PRIVATE_TARGETS") == "true" || os.Getenv("ALLOW_PRIVATE_TARGETS") == "1"
	workerConcurrency, err := parseWorkerConcurrency(os.Getenv("WORKER_CONCURRENCY"))
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, dbURL)
	if err != nil {
		return err
	}
	defer st.Close()

	if err := st.Migrate(ctx, migrations.Files); err != nil {
		return err
	}

	reg := metrics.New()
	w := worker.New(st, logger, worker.Config{
		Concurrency:         workerConcurrency,
		SigningSecret:       os.Getenv("SIGNING_SECRET"),
		AllowPrivateTargets: allowPrivate,
		Metrics:             reg,
	})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		w.Run(ctx)
	}()

	handler := api.New(st, logger)
	handler.AllowPrivateTargets(allowPrivate)
	handler.SetAPIKey(os.Getenv("API_KEY"))
	handler.SetMetrics(reg)
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("server listening", "addr", addr, "worker_concurrency", workerConcurrency)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		stop()
		<-workerDone
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		<-workerDone
		return err
	}
	<-workerDone
	logger.Info("shutdown complete")
	return nil
}

func parseWorkerConcurrency(raw string) (int, error) {
	if raw == "" {
		return 1, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("WORKER_CONCURRENCY must be a positive integer, got %q", raw)
	}
	return n, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
