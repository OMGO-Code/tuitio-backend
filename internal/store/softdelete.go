package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Soft delete keeps a row in place and stamps deleted_at. Every normal query in
// this package filters deleted_at IS NULL, so a deleted grant or institution
// disappears from the API while its data stays available to the admin endpoints
// for inspection and restore. A purge removes the row for good once the
// retention period has passed.

// ErrAlreadyDeleted is returned by a soft delete that found the row already
// deleted, so the handler can answer 409 instead of a misleading 404.
var ErrAlreadyDeleted = errors.New("row already deleted")

// ErrNotDeleted is returned by a restore that found the row present but not
// soft-deleted.
var ErrNotDeleted = errors.New("row is not deleted")

// SoftDeleteGrant stamps deleted_at on a grant. It returns pgx.ErrNoRows when
// the grant does not exist and ErrAlreadyDeleted when it is already deleted.
func (s *Store) SoftDeleteGrant(ctx context.Context, grantID int64) (time.Time, error) {
	var deletedAt time.Time
	err := s.pool.QueryRow(ctx, `
		UPDATE grants SET deleted_at = now()
		WHERE grant_id = $1 AND deleted_at IS NULL
		RETURNING deleted_at`, grantID).Scan(&deletedAt)
	if err == nil {
		return deletedAt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, err
	}
	var existing *time.Time
	if err := s.pool.QueryRow(ctx, `SELECT deleted_at FROM grants WHERE grant_id = $1`, grantID).Scan(&existing); err != nil {
		return time.Time{}, err // pgx.ErrNoRows: no such grant
	}
	return *existing, ErrAlreadyDeleted
}

// RestoreGrant clears a grant's deleted_at stamp. It returns pgx.ErrNoRows when
// the grant does not exist and ErrNotDeleted when it is not deleted.
func (s *Store) RestoreGrant(ctx context.Context, grantID int64) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE grants SET deleted_at = NULL WHERE grant_id = $1 AND deleted_at IS NOT NULL`, grantID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	return s.restoreMissGrant(ctx, grantID)
}

// SoftDeleteInstitution stamps deleted_at on an institution.
func (s *Store) SoftDeleteInstitution(ctx context.Context, address string) (time.Time, error) {
	var deletedAt time.Time
	err := s.pool.QueryRow(ctx, `
		UPDATE institutions SET deleted_at = now()
		WHERE address = $1 AND deleted_at IS NULL
		RETURNING deleted_at`, address).Scan(&deletedAt)
	if err == nil {
		return deletedAt, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, err
	}
	var existing *time.Time
	if err := s.pool.QueryRow(ctx, `SELECT deleted_at FROM institutions WHERE address = $1`, address).Scan(&existing); err != nil {
		return time.Time{}, err // pgx.ErrNoRows: no such institution
	}
	return *existing, ErrAlreadyDeleted
}

// RestoreInstitution clears an institution's deleted_at stamp.
func (s *Store) RestoreInstitution(ctx context.Context, address string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE institutions SET deleted_at = NULL WHERE address = $1 AND deleted_at IS NOT NULL`, address)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	return s.restoreMissInstitution(ctx, address)
}

// restoreMissGrant turns a no-op grant restore into the right error: pgx.ErrNoRows
// when the row does not exist at all, ErrNotDeleted when it was never deleted.
func (s *Store) restoreMissGrant(ctx context.Context, grantID int64) error {
	var deletedAt *time.Time
	if err := s.pool.QueryRow(ctx, `SELECT deleted_at FROM grants WHERE grant_id = $1`, grantID).Scan(&deletedAt); err != nil {
		return err
	}
	return ErrNotDeleted
}

// restoreMissInstitution is the institution counterpart of restoreMissGrant.
func (s *Store) restoreMissInstitution(ctx context.Context, address string) error {
	var deletedAt *time.Time
	if err := s.pool.QueryRow(ctx, `SELECT deleted_at FROM institutions WHERE address = $1`, address).Scan(&deletedAt); err != nil {
		return err
	}
	return ErrNotDeleted
}

// DeletedGrants lists soft-deleted grants, newest deletion first, for the admin
// restore view.
func (s *Store) DeletedGrants(ctx context.Context, limit int) ([]Grant, error) {
	if limit < 1 || limit > MaxPageLimit {
		limit = DefaultPageLimit
	}
	rows, err := s.pool.Query(ctx, `
		SELECT grant_id, sponsor, beneficiary, institution, token, term_amount, terms_total,
		       next_term, status, created_at, deleted_at
		FROM grants
		WHERE deleted_at IS NOT NULL
		ORDER BY deleted_at DESC, grant_id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Grant, 0)
	for rows.Next() {
		var g Grant
		if err := rows.Scan(&g.GrantID, &g.Sponsor, &g.Beneficiary, &g.Institution, &g.Token,
			&g.TermAmount, &g.TermsTotal, &g.NextTerm, &g.Status, &g.CreatedAt,
			&g.DeletedAt); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// DeletedInstitutions lists soft-deleted institutions, newest deletion first.
func (s *Store) DeletedInstitutions(ctx context.Context, limit int) ([]Institution, error) {
	if limit < 1 || limit > MaxPageLimit {
		limit = DefaultPageLimit
	}
	rows, err := s.pool.Query(ctx, `
		SELECT address, payout, name, country, status, registered_at, deleted_at
		FROM institutions
		WHERE deleted_at IS NOT NULL
		ORDER BY deleted_at DESC, address DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Institution, 0)
	for rows.Next() {
		var i Institution
		if err := rows.Scan(&i.Address, &i.Payout, &i.Name, &i.Country, &i.Status, &i.RegisteredAt, &i.DeletedAt); err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, rows.Err()
}

// PurgeResult reports how many rows a purge removed for good.
type PurgeResult struct {
	GrantsPurged       int64 `json:"grants_purged"`
	InstitutionsPurged int64 `json:"institutions_purged"`
	TermsPurged        int64 `json:"terms_purged"`
}

// PurgeDeleted permanently removes grants and institutions whose deleted_at is
// older than cutoff, together with the terms of any purged grant. It runs in one
// transaction so a grant never disappears while its terms stay behind.
func (s *Store) PurgeDeleted(ctx context.Context, cutoff time.Time) (PurgeResult, error) {
	var res PurgeResult
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return res, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	termsTag, err := tx.Exec(ctx, `
		DELETE FROM terms WHERE grant_id IN (
			SELECT grant_id FROM grants WHERE deleted_at IS NOT NULL AND deleted_at < $1
		)`, cutoff)
	if err != nil {
		return res, err
	}
	res.TermsPurged = termsTag.RowsAffected()

	grantsTag, err := tx.Exec(ctx,
		`DELETE FROM grants WHERE deleted_at IS NOT NULL AND deleted_at < $1`, cutoff)
	if err != nil {
		return res, err
	}
	res.GrantsPurged = grantsTag.RowsAffected()

	instTag, err := tx.Exec(ctx,
		`DELETE FROM institutions WHERE deleted_at IS NOT NULL AND deleted_at < $1`, cutoff)
	if err != nil {
		return res, err
	}
	res.InstitutionsPurged = instTag.RowsAffected()

	return res, tx.Commit(ctx)
}

// CountDeleted reports how many soft-deleted grants and institutions are still
// waiting for restore or purge. The health dashboard shows it so an operator
// can see the size of the pending-delete set.
func (s *Store) CountDeleted(ctx context.Context) (grants, institutions int64, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT (SELECT COUNT(*) FROM grants WHERE deleted_at IS NOT NULL),
		       (SELECT COUNT(*) FROM institutions WHERE deleted_at IS NOT NULL)`,
	).Scan(&grants, &institutions)
	return grants, institutions, err
}
