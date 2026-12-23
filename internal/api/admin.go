package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/tetedu/tuitio-backend/internal/store"
)

// Admin authentication. When ADMIN_TOKEN is set, every /api/admin route requires
// `Authorization: Bearer <token>`. With no token configured the routes are open,
// which keeps local development frictionless; production deployments should
// set it.
func (s *Server) WithAdminToken(token string) *Server {
	s.adminToken = token
	return s
}

func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if s.adminToken == "" {
		return true
	}
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) || strings.TrimPrefix(auth, prefix) != s.adminToken {
		writeError(w, http.StatusUnauthorized, "admin token required")
		return false
	}
	return true
}

// deletedGrants lists soft-deleted grants so an operator can review and restore
// them. Normal grant queries never return these rows.
func (s *Server) deletedGrants(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	limit, err := store.ParsePageLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 200")
		return
	}
	items, err := s.store.DeletedGrants(r.Context(), limit)
	if err != nil {
		writeInternal(w, r, "list deleted grants", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) deletedInstitutions(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	limit, err := store.ParsePageLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 200")
		return
	}
	items, err := s.store.DeletedInstitutions(r.Context(), limit)
	if err != nil {
		writeInternal(w, r, "list deleted institutions", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// deleteGrant soft-deletes a grant. The row stays in the database until the
// retention period passes, so an accidental delete is recoverable.
func (s *Server) deleteGrant(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id, ok := parseID(w, r.PathValue("id"))
	if !ok {
		return
	}
	deletedAt, err := s.store.SoftDeleteGrant(r.Context(), id)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "grant not found")
		return
	case errors.Is(err, store.ErrAlreadyDeleted):
		writeJSON(w, http.StatusConflict, map[string]any{"error": "grant already deleted", "deleted_at": deletedAt})
		return
	case err != nil:
		writeInternal(w, r, "soft delete grant", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"grant_id": id, "deleted_at": deletedAt})
}

func (s *Server) restoreGrant(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	id, ok := parseID(w, r.PathValue("id"))
	if !ok {
		return
	}
	err := s.store.RestoreGrant(r.Context(), id)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "grant not found")
		return
	case errors.Is(err, store.ErrNotDeleted):
		writeError(w, http.StatusConflict, "grant is not deleted")
		return
	case err != nil:
		writeInternal(w, r, "restore grant", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"grant_id": id, "restored": true})
}

func (s *Server) deleteInstitution(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	address := r.PathValue("address")
	deletedAt, err := s.store.SoftDeleteInstitution(r.Context(), address)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "institution not found")
		return
	case errors.Is(err, store.ErrAlreadyDeleted):
		writeJSON(w, http.StatusConflict, map[string]any{"error": "institution already deleted", "deleted_at": deletedAt})
		return
	case err != nil:
		writeInternal(w, r, "soft delete institution", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"address": address, "deleted_at": deletedAt})
}

func (s *Server) restoreInstitution(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	address := r.PathValue("address")
	err := s.store.RestoreInstitution(r.Context(), address)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(w, http.StatusNotFound, "institution not found")
		return
	case errors.Is(err, store.ErrNotDeleted):
		writeError(w, http.StatusConflict, "institution is not deleted")
		return
	case err != nil:
		writeInternal(w, r, "restore institution", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"address": address, "restored": true})
}

// purge permanently removes rows whose retention period has passed. The
// background loop calls the same store method on its own schedule; this route
// exists so an operator can force a pass. ?retention_seconds= overrides the
// configured retention for this call only.
func (s *Server) purge(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	retention := time.Duration(s.retentionSeconds) * time.Second
	if raw := r.URL.Query().Get("retention_seconds"); raw != "" {
		n, err := parseNonNegativeInt(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "retention_seconds must be a non-negative integer")
			return
		}
		retention = time.Duration(n) * time.Second
	}
	cutoff := time.Now().Add(-retention)
	res, err := s.store.PurgeDeleted(r.Context(), cutoff)
	if err != nil {
		writeInternal(w, r, "purge deleted rows", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cutoff": cutoff.UTC(),
		"result": res,
	})
}

// gaps reports the ledger ranges the indexer had to skip, newest first.
func (s *Server) gaps(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	limit, err := store.ParsePageLimit(r.URL.Query().Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 200")
		return
	}
	items, err := s.store.Gaps(r.Context(), limit)
	if err != nil {
		writeInternal(w, r, "list indexer gaps", err)
		return
	}
	summary, err := s.store.GapSummary(r.Context())
	if err != nil {
		writeInternal(w, r, "gap summary", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "summary": summary})
}
