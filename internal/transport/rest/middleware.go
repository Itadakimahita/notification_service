package rest

import (
	"errors"
	"net/http"

	"notification-service/internal/auth"
	"notification-service/internal/httpx"
)

// authMiddleware authenticates the API key and enforces the producer quota.
func authMiddleware(a *auth.Authenticator) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			producer, err := a.Check(r.Header.Get("Authorization"))
			switch {
			case errors.Is(err, auth.ErrBadKey):
				httpx.Error(w, http.StatusUnauthorized, err.Error())
				return
			case errors.Is(err, auth.ErrQuota):
				w.Header().Set("Retry-After", "1")
				httpx.Error(w, http.StatusTooManyRequests, err.Error())
				return
			}
			next.ServeHTTP(w, r.WithContext(auth.WithProducer(r.Context(), producer)))
		})
	}
}
