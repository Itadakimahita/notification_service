package rest

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"

	"notification-service/internal/auth"
	"notification-service/internal/httpx"
	"notification-service/internal/ingest"
)

const (
	maxBodyBytes   = 4 << 20
	idempotencyHdr = "Idempotency-Key"
)

type Deps struct {
	Ingest    *ingest.Service
	Users     Users
	Templates Templates
	Inbox     Inbox
	Campaigns Campaigns
	Blob      Presigner
	Auth      *auth.Authenticator
}

type Server struct {
	ingest    *ingest.Service
	users     Users
	templates Templates
	inbox     Inbox
	campaigns Campaigns
	blob      Presigner
	auth      *auth.Authenticator
}

// NewServer builds the REST transport.
func NewServer(d Deps) *Server {
	return &Server{ingest: d.Ingest, users: d.Users, templates: d.Templates, inbox: d.Inbox, campaigns: d.Campaigns, blob: d.Blob, auth: d.Auth}
}

// Router returns the HTTP handler tree.
func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(httpx.Metrics)
	r.Group(func(r chi.Router) {
		r.Use(authMiddleware(s.auth))
		r.Post("/v1/notifications", s.create)
		r.Post("/v1/notifications/batch", s.batch)
		r.Get("/v1/notifications/{id}", s.get)
		r.Put("/v1/users/{id}", s.putProfile)
		r.Put("/v1/users/{id}/preferences", s.putPreferences)
		r.Post("/v1/users/{id}/devices", s.addDevice)
		r.Delete("/v1/users/{id}/devices/{device_id}", s.removeDevice)
		r.Post("/v1/templates", s.putTemplate)
		r.Post("/v1/campaigns", s.createCampaign)
		r.Get("/v1/campaigns/{id}", s.getCampaign)
		for _, action := range []string{"start", "pause", "resume", "cancel"} {
			r.Post("/v1/campaigns/{id}/"+action, s.transition(action))
		}
		r.Get("/v1/users/{id}/inbox", s.listInbox)
		r.Post("/v1/users/{id}/inbox/{item_id}/read", s.markRead)
	})
	return r
}

// ingestError maps service errors to HTTP status codes.
func ingestError(w http.ResponseWriter, err error) {
	var ve *ingest.ValidationError
	switch {
	case errors.As(err, &ve):
		httpx.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ingest.ErrNotFound):
		httpx.Error(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ingest.ErrUnavailable):
		w.Header().Set("Retry-After", "1")
		httpx.Error(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, ingest.ErrOverloaded):
		w.Header().Set("Retry-After", "1")
		httpx.Error(w, http.StatusTooManyRequests, err.Error())
	default:
		httpx.Error(w, http.StatusInternalServerError, err.Error())
	}
}

// create accepts a single notification and returns 202 once it is durably stored.
func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if !decode(w, r, &req) {
		return
	}
	in := req.input()
	in.IdempotencyKey = r.Header.Get(idempotencyHdr)
	res, err := s.ingest.Accept(r.Context(), auth.Producer(r.Context()), in)
	if err != nil {
		ingestError(w, err)
		return
	}
	httpx.JSON(w, http.StatusAccepted, createResponse{NotificationID: res.NotificationID, Duplicate: res.Duplicate})
}

// batch accepts up to 1000 notifications and reports a result per item.
func (s *Server) batch(w http.ResponseWriter, r *http.Request) {
	var req batchRequest
	if !decode(w, r, &req) {
		return
	}
	items := make([]ingest.Input, len(req.Items))
	for i, it := range req.Items {
		items[i] = it.input()
	}
	res, err := s.ingest.AcceptBatch(r.Context(), auth.Producer(r.Context()), items)
	if err != nil {
		ingestError(w, err)
		return
	}
	out := make([]batchItemResult, len(res))
	for i, it := range res {
		out[i] = batchItemResult{Index: it.Index, NotificationID: it.NotificationID, Duplicate: it.Duplicate}
		if it.Err != nil {
			out[i] = batchItemResult{Index: it.Index, Error: it.Err.Error()}
		}
	}
	httpx.JSON(w, http.StatusMultiStatus, map[string]any{"results": out})
}

// get returns the notification and its per-channel delivery status.
func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	n, err := s.ingest.Get(r.Context(), auth.Producer(r.Context()), chi.URLParam(r, "id"))
	if err != nil {
		ingestError(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, n)
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return false
	}
	return true
}
