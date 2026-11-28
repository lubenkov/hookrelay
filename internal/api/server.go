package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/lubenkov/hookrelay/internal/queue"
	"github.com/lubenkov/hookrelay/internal/store"
)

type Options struct {
	MaxBodyBytes       int64
	MaxDeliveryTimeout time.Duration
	MetricsHandler     http.Handler
}

type Server struct {
	store     *store.Store
	waker     *queue.Waker
	logger    *slog.Logger
	options   Options
	startedAt time.Time
}

func New(storage *store.Store, waker *queue.Waker, logger *slog.Logger, options Options) *Server {
	if options.MaxBodyBytes <= 0 {
		options.MaxBodyBytes = 1 << 20
	}
	if options.MaxDeliveryTimeout <= 0 {
		options.MaxDeliveryTimeout = 30 * time.Second
	}
	return &Server{
		store:     storage,
		waker:     waker,
		logger:    logger.With("component", "api"),
		options:   options,
		startedAt: time.Now(),
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	if s.options.MetricsHandler != nil {
		mux.Handle("GET /metrics", s.options.MetricsHandler)
	}
	mux.HandleFunc("POST /v1/endpoints", s.createEndpoint)
	mux.HandleFunc("GET /v1/endpoints", s.listEndpoints)
	mux.HandleFunc("GET /v1/endpoints/{id}", s.getEndpoint)
	mux.HandleFunc("PATCH /v1/endpoints/{id}", s.patchEndpoint)
	mux.HandleFunc("POST /v1/endpoints/{id}/events", s.ingestEvent)
	mux.HandleFunc("GET /v1/dlq", s.listDead)
	mux.HandleFunc("POST /v1/dlq/{id}/replay", s.replayDelivery)
	mux.HandleFunc("POST /v1/dlq/replay", s.replayBatch)
	return s.recoverPanic(s.logRequests(mux))
}

func (s *Server) ingestEvent(w http.ResponseWriter, r *http.Request) {
	endpointID := r.PathValue("id")
	if !isUUID(endpointID) {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 1 || len(key) > 255 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required and must be at most 255 characters")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.options.MaxBodyBytes)
	payload, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload too large")
			return
		}
		writeError(w, http.StatusBadRequest, "read payload")
		return
	}
	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/json"
	}
	if len(contentType) > 100 {
		writeError(w, http.StatusBadRequest, "Content-Type header is too long")
		return
	}
	result, err := s.store.IngestEvent(r.Context(), endpointID, key, payload, contentType)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeError(w, http.StatusNotFound, "endpoint not found")
		case errors.Is(err, store.ErrEndpointDisabled):
			writeError(w, http.StatusConflict, "endpoint is disabled")
		case errors.Is(err, store.ErrIdempotencyConflict):
			writeError(w, http.StatusConflict, "idempotency key reused with a different payload")
		default:
			s.internalError(w, "ingest event", err)
		}
		return
	}
	if !result.Duplicate && s.waker != nil {
		s.waker.Wake()
	}
	status := http.StatusAccepted
	if result.Duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{
		"event_id":    result.EventID,
		"delivery_id": result.DeliveryID,
		"duplicate":   result.Duplicate,
	})
}

func (s *Server) internalError(w http.ResponseWriter, operation string, err error) {
	s.logger.Error(operation, "error", err)
	writeError(w, http.StatusInternalServerError, "internal server error")
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func isUUID(value string) bool {
	var id pgtype.UUID
	return id.Scan(value) == nil
}
