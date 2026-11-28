package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lubenkov/hookrelay/internal/security"
	"github.com/lubenkov/hookrelay/internal/store"
)

type createEndpointRequest struct {
	Name               string     `json:"name"`
	URL                string     `json:"url"`
	PrimarySecret      string     `json:"primary_secret"`
	SecondarySecret    string     `json:"secondary_secret"`
	SecondaryExpiresAt *time.Time `json:"secondary_expires_at"`
	MaxAttempts        int        `json:"max_attempts"`
	TimeoutMS          int        `json:"timeout_ms"`
}

type patchEndpointRequest struct {
	URL                *string    `json:"url"`
	PrimarySecret      *string    `json:"primary_secret"`
	SecondarySecret    *string    `json:"secondary_secret"`
	SecondaryExpiresAt *time.Time `json:"secondary_expires_at"`
	MaxAttempts        *int       `json:"max_attempts"`
	TimeoutMS          *int       `json:"timeout_ms"`
	Disabled           *bool      `json:"disabled"`
}

type endpointResponse struct {
	ID                 string     `json:"id"`
	Name               string     `json:"name"`
	URL                string     `json:"url"`
	HasSecondarySecret bool       `json:"has_secondary_secret"`
	SecondaryExpiresAt *time.Time `json:"secondary_expires_at,omitempty"`
	MaxAttempts        int        `json:"max_attempts"`
	TimeoutMS          int        `json:"timeout_ms"`
	Disabled           bool       `json:"disabled"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var request createEndpointRequest
	if err := decodeJSON(w, r, &request, 64<<10); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	request.Name = strings.TrimSpace(request.Name)
	request.URL = strings.TrimSpace(request.URL)
	if request.MaxAttempts == 0 {
		request.MaxAttempts = 8
	}
	if request.TimeoutMS == 0 {
		request.TimeoutMS = int(s.options.MaxDeliveryTimeout.Milliseconds())
	}
	if err := s.validateEndpoint(request.Name, request.URL, request.PrimarySecret, request.SecondarySecret, request.SecondaryExpiresAt, request.MaxAttempts, request.TimeoutMS); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	endpoint, err := s.store.CreateEndpoint(r.Context(), store.EndpointInput{
		Name:               request.Name,
		URL:                request.URL,
		PrimarySecret:      request.PrimarySecret,
		SecondarySecret:    request.SecondarySecret,
		SecondaryExpiresAt: request.SecondaryExpiresAt,
		MaxAttempts:        request.MaxAttempts,
		TimeoutMS:          request.TimeoutMS,
	})
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeError(w, http.StatusConflict, "endpoint name already exists")
			return
		}
		s.internalError(w, "create endpoint", err)
		return
	}
	w.Header().Set("Location", "/v1/endpoints/"+endpoint.ID)
	writeJSON(w, http.StatusCreated, toEndpointResponse(endpoint))
}

func (s *Server) getEndpoint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !isUUID(id) {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}
	endpoint, err := s.store.GetEndpoint(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "endpoint not found")
			return
		}
		s.internalError(w, "get endpoint", err)
		return
	}
	writeJSON(w, http.StatusOK, toEndpointResponse(endpoint))
}

func (s *Server) listEndpoints(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := pagination(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	endpoints, err := s.store.ListEndpoints(r.Context(), limit, offset)
	if err != nil {
		s.internalError(w, "list endpoints", err)
		return
	}
	items := make([]endpointResponse, 0, len(endpoints))
	for _, endpoint := range endpoints {
		items = append(items, toEndpointResponse(endpoint))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "limit": limit, "offset": offset})
}

func (s *Server) patchEndpoint(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !isUUID(id) {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}
	var request patchEndpointRequest
	if err := decodeJSON(w, r, &request, 64<<10); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	existing, err := s.store.GetEndpoint(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "endpoint not found")
			return
		}
		s.internalError(w, "load endpoint for patch", err)
		return
	}
	patch := store.EndpointPatch{
		URL:                request.URL,
		PrimarySecret:      request.PrimarySecret,
		SecondarySecret:    request.SecondarySecret,
		SecondaryExpiresAt: request.SecondaryExpiresAt,
		MaxAttempts:        request.MaxAttempts,
		TimeoutMS:          request.TimeoutMS,
		Disabled:           request.Disabled,
	}
	if patch.URL != nil {
		value := strings.TrimSpace(*patch.URL)
		patch.URL = &value
		if err := security.ValidateTarget(value); err != nil {
			writeError(w, http.StatusBadRequest, "invalid url: "+err.Error())
			return
		}
	}
	if patch.PrimarySecret != nil && len(*patch.PrimarySecret) < 16 {
		writeError(w, http.StatusBadRequest, "primary_secret must be at least 16 characters")
		return
	}
	if patch.SecondarySecret != nil {
		if *patch.SecondarySecret == "" {
			patch.SecondaryExpiresAt = nil
		} else if patch.SecondaryExpiresAt == nil {
			if existing.SecondarySecret == nil || !expiresInFuture(existing.SecondaryExpiresAt) {
				writeError(w, http.StatusBadRequest, "secondary_expires_at is required for a new secondary secret")
				return
			}
		}
	}
	if patch.SecondarySecret != nil && *patch.SecondarySecret != "" && !expiresInFuture(patch.SecondaryExpiresAt) {
		if patch.SecondaryExpiresAt != nil {
			writeError(w, http.StatusBadRequest, "secondary_expires_at must be in the future")
			return
		}
	}
	if patch.SecondarySecret == nil && patch.SecondaryExpiresAt != nil {
		if existing.SecondarySecret == nil {
			writeError(w, http.StatusBadRequest, "secondary secret is not configured")
			return
		}
		if !expiresInFuture(patch.SecondaryExpiresAt) {
			writeError(w, http.StatusBadRequest, "secondary_expires_at must be in the future")
			return
		}
	}
	if patch.MaxAttempts != nil && (*patch.MaxAttempts < 1 || *patch.MaxAttempts > 100) {
		writeError(w, http.StatusBadRequest, "max_attempts must be between 1 and 100")
		return
	}
	if patch.TimeoutMS != nil && !s.validTimeout(*patch.TimeoutMS) {
		writeError(w, http.StatusBadRequest, "timeout_ms is outside the allowed range")
		return
	}
	if patch.URL == nil && patch.PrimarySecret == nil && patch.SecondarySecret == nil &&
		patch.SecondaryExpiresAt == nil && patch.MaxAttempts == nil && patch.TimeoutMS == nil && patch.Disabled == nil {
		writeError(w, http.StatusBadRequest, "patch contains no fields")
		return
	}
	endpoint, err := s.store.PatchEndpoint(r.Context(), id, patch)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "endpoint not found")
			return
		}
		if errors.Is(err, store.ErrConflict) {
			writeError(w, http.StatusConflict, "endpoint update conflicts with existing data")
			return
		}
		s.internalError(w, "patch endpoint", err)
		return
	}
	writeJSON(w, http.StatusOK, toEndpointResponse(endpoint))
}

func (s *Server) validateEndpoint(name, target, primarySecret, secondarySecret string, expiresAt *time.Time, maxAttempts, timeoutMS int) error {
	if len(name) < 1 || len(name) > 100 {
		return errors.New("name must be between 1 and 100 characters")
	}
	if len(target) < 1 || len(target) > 2048 {
		return errors.New("url must be between 1 and 2048 characters")
	}
	if err := security.ValidateTarget(target); err != nil {
		return errors.New("invalid url: " + err.Error())
	}
	if len(primarySecret) < 16 {
		return errors.New("primary_secret must be at least 16 characters")
	}
	if len(secondarySecret) > 0 {
		if len(secondarySecret) < 16 {
			return errors.New("secondary_secret must be at least 16 characters")
		}
		if !expiresInFuture(expiresAt) {
			return errors.New("secondary_expires_at must be in the future")
		}
	} else if expiresAt != nil {
		return errors.New("secondary_expires_at requires secondary_secret")
	}
	if maxAttempts < 1 || maxAttempts > 100 {
		return errors.New("max_attempts must be between 1 and 100")
	}
	if !s.validTimeout(timeoutMS) {
		return errors.New("timeout_ms is outside the allowed range")
	}
	return nil
}

func (s *Server) validTimeout(timeoutMS int) bool {
	return timeoutMS >= 100 && time.Duration(timeoutMS)*time.Millisecond <= s.options.MaxDeliveryTimeout
}

func toEndpointResponse(endpoint store.Endpoint) endpointResponse {
	return endpointResponse{
		ID:                 endpoint.ID,
		Name:               endpoint.Name,
		URL:                endpoint.URL,
		HasSecondarySecret: endpoint.SecondarySecret != nil,
		SecondaryExpiresAt: endpoint.SecondaryExpiresAt,
		MaxAttempts:        endpoint.MaxAttempts,
		TimeoutMS:          endpoint.TimeoutMS,
		Disabled:           endpoint.Disabled,
		CreatedAt:          endpoint.CreatedAt,
		UpdatedAt:          endpoint.UpdatedAt,
	}
}
