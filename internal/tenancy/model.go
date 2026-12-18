// Package tenancy manages organizations, memberships, and scoped API keys.
package tenancy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

type Role string

const (
	RoleOwner     Role = "OWNER"
	RoleAdmin     Role = "ADMIN"
	RoleDeveloper Role = "DEVELOPER"
	RoleViewer    Role = "VIEWER"
)

var validScopes = []string{"ingest", "playback", "worker", "admin"}

func IsValidScope(s string) bool {
	return slices.Contains(validScopes, s)
}

type Org struct {
	ID                 uuid.UUID `json:"id"`
	Name               string    `json:"name"`
	Slug               string    `json:"slug"`
	MaxConcurrentTasks int       `json:"max_concurrent_tasks"`
	CreatedAt          time.Time `json:"created_at"`
}

type APIKey struct {
	ID         uuid.UUID  `json:"id"`
	OrgID      uuid.UUID  `json:"org_id"`
	Name       string     `json:"name"`
	KeyPrefix  string     `json:"key_prefix"`
	KeyHash    string     `json:"-"`
	Scopes     []string   `json:"scopes"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	CreatedBy  *uuid.UUID `json:"created_by,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// GenerateAPIKey creates a random token with the given prefix (e.g. "bm_live"),
// returning the plaintext secret (shown once), its display prefix, and SHA-256 hash.
func GenerateAPIKey(prefix string) (plaintext, keyPrefix, hash string, err error) {
	if prefix == "" {
		prefix = "bm_live"
	}
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		return "", "", "", fmt.Errorf("random bytes: %w", err)
	}
	secret := hex.EncodeToString(raw)
	plaintext = prefix + "_" + secret
	keyPrefix = plaintext[:min(len(plaintext), len(prefix)+9)]
	hash = HashToken(plaintext)
	return plaintext, keyPrefix, hash, nil
}

// HashToken returns the SHA-256 hex digest of a bearer token or API key.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}
