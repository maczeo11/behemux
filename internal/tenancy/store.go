package tenancy

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/maczeo11/behemux/internal/platform/errs"
	"github.com/maczeo11/behemux/internal/platform/postgres"
)

type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// CreateOrg creates an organization and assigns ownerID as OWNER atomically.
func (s *Store) CreateOrg(ctx context.Context, ownerID uuid.UUID, name, slug string, maxConcurrent int) (*Org, error) {
	if maxConcurrent <= 0 {
		maxConcurrent = 8
	}
	o := &Org{
		ID:                 uuid.New(),
		Name:               strings.TrimSpace(name),
		Slug:               strings.ToLower(strings.TrimSpace(slug)),
		MaxConcurrentTasks: maxConcurrent,
	}
	err := postgres.NewTxRunner(s.pool).Do(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			INSERT INTO orgs (id, name, slug, max_concurrent_tasks)
			VALUES ($1, $2, $3, $4)
			RETURNING created_at`,
			o.ID, o.Name, o.Slug, o.MaxConcurrentTasks).Scan(&o.CreatedAt); err != nil {
			if postgres.IsUnique(err) {
				return errs.Conflict("ORG_SLUG_TAKEN", "organization slug already exists")
			}
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO org_memberships (org_id, user_id, role)
			VALUES ($1, $2, 'OWNER')`, o.ID, ownerID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return o, nil
}

// GetMembershipRole returns the caller's role in orgID, or ("", false) if not a member.
func (s *Store) GetMembershipRole(ctx context.Context, orgID, userID uuid.UUID) (Role, bool, error) {
	var role string
	err := s.pool.QueryRow(ctx, `
		SELECT role FROM org_memberships WHERE org_id = $1 AND user_id = $2`,
		orgID, userID).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return Role(role), true, nil
}

// CreateAPIKey stores a hashed API key and returns its metadata alongside the plaintext secret.
func (s *Store) CreateAPIKey(ctx context.Context, orgID, createdBy uuid.UUID, name string, scopes []string) (*APIKey, string, error) {
	plaintext, prefix, hash, err := GenerateAPIKey("bm_live")
	if err != nil {
		return nil, "", err
	}
	k := &APIKey{
		ID:        uuid.New(),
		OrgID:     orgID,
		Name:      strings.TrimSpace(name),
		KeyPrefix: prefix,
		KeyHash:   hash,
		Scopes:    scopes,
		CreatedBy: &createdBy,
	}
	err = s.pool.QueryRow(ctx, `
		INSERT INTO api_keys (id, org_id, name, key_prefix, key_hash, scopes, created_by)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at`,
		k.ID, k.OrgID, k.Name, k.KeyPrefix, k.KeyHash, k.Scopes, createdBy).Scan(&k.CreatedAt)
	if err != nil {
		return nil, "", fmt.Errorf("insert api key: %w", err)
	}
	return k, plaintext, nil
}

// ListAPIKeys returns active and revoked keys for orgID without exposing hashes.
func (s *Store) ListAPIKeys(ctx context.Context, orgID uuid.UUID) ([]APIKey, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, org_id, name, key_prefix, scopes, revoked_at, last_used_at, created_by, created_at
		  FROM api_keys
		 WHERE org_id = $1
		 ORDER BY created_at DESC`, orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []APIKey
	for rows.Next() {
		var k APIKey
		if err := rows.Scan(&k.ID, &k.OrgID, &k.Name, &k.KeyPrefix, &k.Scopes, &k.RevokedAt, &k.LastUsedAt, &k.CreatedBy, &k.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// RevokeAPIKey marks an API key revoked.
func (s *Store) RevokeAPIKey(ctx context.Context, orgID, keyID uuid.UUID) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE api_keys SET revoked_at = now()
		 WHERE id = $1 AND org_id = $2 AND revoked_at IS NULL`,
		keyID, orgID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// LookupAPIKey resolves an unrevoked API key by its plaintext token.
func (s *Store) LookupAPIKey(ctx context.Context, plaintext string) (*APIKey, error) {
	hash := HashToken(plaintext)
	var k APIKey
	err := s.pool.QueryRow(ctx, `
		UPDATE api_keys
		   SET last_used_at = now()
		 WHERE key_hash = $1 AND revoked_at IS NULL
		RETURNING id, org_id, name, key_prefix, scopes, created_by, created_at`,
		hash).Scan(&k.ID, &k.OrgID, &k.Name, &k.KeyPrefix, &k.Scopes, &k.CreatedBy, &k.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &k, nil
}
