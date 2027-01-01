package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Custard-dev/hookd/internal/metrics"
	"github.com/Custard-dev/hookd/internal/netguard"
	"github.com/Custard-dev/hookd/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB

type Repository interface {
	Ping(ctx context.Context) error
	Enqueue(ctx context.Context, in store.EnqueueInput) (store.Delivery, bool, error)
	Get(ctx context.Context, id string) (store.Delivery, error)
	List(ctx context.Context, status string, limit int) ([]store.Delivery, error)
	ListAttempts(ctx context.Context, deliveryID string) ([]store.Attempt, error)
	Retry(ctx context.Context, id string, now time.Time) (store.Delivery, error)
}

type Server struct {
	repo                Repository
	logger              *slog.Logger
	mux                 *http.ServeMux
	allowPrivateTargets bool
	apiKey              string
	metrics             *metrics.Registry
}

func (s *Server) AllowPrivateTargets(allow bool) {
	s.allowPrivateTargets = allow
}

func (s *Server) SetAPIKey(key string) {
	s.apiKey = key
}

func (s *Server) SetMetrics(m *metrics.Registry) {
	s.metrics = m
}

func New(repo Repository, logger *slog.Logger) *Server {
	s := &Server{
		repo:   repo,
		logger: logger,
		mux:    http.NewServeMux(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /deliveries", s.handleCreateDelivery)
	s.mux.HandleFunc("GET /deliveries", s.handleListDeliveries)
	s.mux.HandleFunc("GET /deliveries/{id}", s.handleGetDelivery)
	s.mux.HandleFunc("GET /deliveries/{id}/attempts", s.handleListAttempts)
	s.mux.HandleFunc("POST /deliveries/{id}/retry", s.handleRetryDelivery)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.metrics != nil {
		s.metrics.HTTPRequests.Add(1)
	}
	if s.apiKey != "" && r.URL.Path != "/healthz" {
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, prefix) ||
			subtle.ConstantTimeCompare([]byte(auth[len(prefix):]), []byte(s.apiKey)) != 1 {
			if s.metrics != nil {
				s.metrics.HTTPUnauthorized.Add(1)
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	if s.metrics == nil {
		writeError(w, http.StatusNotFound, "metrics disabled")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.metrics.WritePrometheus(w)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if err := s.repo.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type createDeliveryRequest struct {
	TargetURL      string          `json:"target_url"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key"`
	MaxAttempts    int             `json:"max_attempts"`
}

func (s *Server) handleCreateDelivery(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	defer r.Body.Close()

	var req createDeliveryRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeError(w, http.StatusBadRequest, "body must contain a single JSON object")
		return
	}

	if !isValidTargetURL(req.TargetURL) {
		writeError(w, http.StatusBadRequest, "target_url must be an absolute http or https URL")
		return
	}
	if !s.allowPrivateTargets {
		if err := netguard.CheckURL(r.Context(), req.TargetURL, nil); err != nil {
			if errors.Is(err, netguard.ErrBlockedTarget) {
				writeError(w, http.StatusBadRequest, "target_url is not allowed")
				return
			}
			writeError(w, http.StatusBadRequest, "could not resolve target_url host")
			return
		}
	}
	if len(req.Payload) == 0 || !json.Valid(req.Payload) {
		writeError(w, http.StatusBadRequest, "payload must be valid JSON")
		return
	}
	if req.MaxAttempts < 0 || req.MaxAttempts > 20 {
		writeError(w, http.StatusBadRequest, "max_attempts must be between 1 and 20")
		return
	}

	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		idemKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}

	d, created, err := s.repo.Enqueue(r.Context(), store.EnqueueInput{
		TargetURL:      req.TargetURL,
		Payload:        req.Payload,
		IdempotencyKey: idemKey,
		MaxAttempts:    req.MaxAttempts,
	})
	if err != nil {
		s.logger.Error("enqueue delivery failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to enqueue delivery")
		return
	}

	status := http.StatusAccepted
	if created {
		if s.metrics != nil {
			s.metrics.DeliveriesEnqueued.Add(1)
		}
	} else {
		status = http.StatusOK
	}
	writeJSON(w, status, d)
}

func (s *Server) handleGetDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	d, err := s.repo.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		s.logger.Error("get delivery failed", "id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to fetch delivery")
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) handleListAttempts(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	attempts, err := s.repo.ListAttempts(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		s.logger.Error("list attempts failed", "id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to list attempts")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"attempts": attempts})
}

func (s *Server) handleRetryDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	d, err := s.repo.Retry(r.Context(), id, time.Now().UTC())
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if errors.Is(err, store.ErrNotRetryable) {
		writeError(w, http.StatusConflict, "only failed deliveries can be retried")
		return
	}
	if err != nil {
		s.logger.Error("retry delivery failed", "id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to retry delivery")
		return
	}
	if s.metrics != nil {
		s.metrics.DeliveriesRetried.Add(1)
	}
	writeJSON(w, http.StatusAccepted, d)
}

func (s *Server) handleListDeliveries(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status != "" && status != store.StatusPending && status != store.StatusSucceeded && status != store.StatusFailed {
		writeError(w, http.StatusBadRequest, "status must be pending, succeeded, or failed")
		return
	}

	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 100")
			return
		}
		limit = n
	}

	items, err := s.repo.List(r.Context(), status, limit)
	if err != nil {
		s.logger.Error("list deliveries failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to list deliveries")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": items})
}

func isValidTargetURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	return u.Scheme == "http" || u.Scheme == "https"
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
