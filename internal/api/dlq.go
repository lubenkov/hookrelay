package api

import (
	"errors"
	"net/http"
	"time"

	"github.com/lubenkov/hookrelay/internal/store"
)

type deadDeliveryResponse struct {
	DeliveryID  string    `json:"delivery_id"`
	EventID     string    `json:"event_id"`
	EndpointID  string    `json:"endpoint_id"`
	Endpoint    string    `json:"endpoint"`
	Attempts    int       `json:"attempts"`
	MaxAttempts int       `json:"max_attempts"`
	LastError   string    `json:"last_error"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type replayBatchRequest struct {
	DeliveryIDs []string `json:"delivery_ids"`
}

func (s *Server) listDead(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := pagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	items, err := s.store.ListDead(r.Context(), limit, offset)
	if err != nil {
		s.internalError(w, "list dead deliveries", err)
		return
	}
	response := make([]deadDeliveryResponse, 0, len(items))
	for _, item := range items {
		response = append(response, deadDeliveryResponse{
			DeliveryID:  item.DeliveryID,
			EventID:     item.EventID,
			EndpointID:  item.EndpointID,
			Endpoint:    item.Endpoint,
			Attempts:    item.Attempts,
			MaxAttempts: item.MaxAttempts,
			LastError:   item.LastError,
			UpdatedAt:   item.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": response, "limit": limit, "offset": offset})
}

func (s *Server) replayDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !isUUID(id) {
		writeError(w, http.StatusBadRequest, "invalid delivery id")
		return
	}
	if err := s.store.ReplayDelivery(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "dead delivery not found")
			return
		}
		s.internalError(w, "replay delivery", err)
		return
	}
	if s.waker != nil {
		s.waker.Wake()
	}
	writeJSON(w, http.StatusOK, map[string]string{"delivery_id": id, "status": "pending"})
}

func (s *Server) replayBatch(w http.ResponseWriter, r *http.Request) {
	var request replayBatchRequest
	if err := decodeJSON(w, r, &request, 64<<10); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(request.DeliveryIDs) == 0 || len(request.DeliveryIDs) > 100 {
		writeError(w, http.StatusBadRequest, "delivery_ids must contain between 1 and 100 ids")
		return
	}
	for _, id := range request.DeliveryIDs {
		if !isUUID(id) {
			writeError(w, http.StatusBadRequest, "delivery_ids contains an invalid id")
			return
		}
	}
	replayed, err := s.store.ReplayBatch(r.Context(), request.DeliveryIDs)
	if err != nil {
		s.internalError(w, "replay delivery batch", err)
		return
	}
	if replayed > 0 && s.waker != nil {
		s.waker.Wake()
	}
	writeJSON(w, http.StatusOK, map[string]any{"replayed": replayed})
}
