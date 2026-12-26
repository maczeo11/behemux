package tenancy

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/maczeo11/behemux/internal/platform/httpx"
)

func init() { gin.SetMode(gin.TestMode) }

type fakeRepo struct {
	orgs    map[uuid.UUID]*Org
	members map[uuid.UUID]map[uuid.UUID]Role
	keys    map[uuid.UUID]*APIKey
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		orgs:    map[uuid.UUID]*Org{},
		members: map[uuid.UUID]map[uuid.UUID]Role{},
		keys:    map[uuid.UUID]*APIKey{},
	}
}

func (f *fakeRepo) CreateOrg(_ context.Context, ownerID uuid.UUID, name, slug string, maxConcurrent int) (*Org, error) {
	if maxConcurrent <= 0 {
		maxConcurrent = 8
	}
	o := &Org{ID: uuid.New(), Name: name, Slug: slug, MaxConcurrentTasks: maxConcurrent, CreatedAt: time.Now()}
	f.orgs[o.ID] = o
	f.members[o.ID] = map[uuid.UUID]Role{ownerID: RoleOwner}
	return o, nil
}

func (f *fakeRepo) GetMembershipRole(_ context.Context, orgID, userID uuid.UUID) (Role, bool, error) {
	m, ok := f.members[orgID]
	if !ok {
		return "", false, nil
	}
	r, ok := m[userID]
	return r, ok, nil
}

func (f *fakeRepo) CreateAPIKey(_ context.Context, orgID, createdBy uuid.UUID, name string, scopes []string) (*APIKey, string, error) {
	plain, prefix, hash, err := GenerateAPIKey("bm_live")
	if err != nil {
		return nil, "", err
	}
	k := &APIKey{ID: uuid.New(), OrgID: orgID, Name: name, KeyPrefix: prefix, KeyHash: hash, Scopes: scopes, CreatedBy: &createdBy, CreatedAt: time.Now()}
	f.keys[k.ID] = k
	return k, plain, nil
}

func (f *fakeRepo) ListAPIKeys(_ context.Context, orgID uuid.UUID) ([]APIKey, error) {
	var out []APIKey
	for _, k := range f.keys {
		if k.OrgID == orgID {
			out = append(out, *k)
		}
	}
	return out, nil
}

func (f *fakeRepo) RevokeAPIKey(_ context.Context, orgID, keyID uuid.UUID) (bool, error) {
	k, ok := f.keys[keyID]
	if !ok || k.OrgID != orgID || k.RevokedAt != nil {
		return false, nil
	}
	now := time.Now()
	k.RevokedAt = &now
	return true, nil
}

func TestGenerateAPIKey_FormatAndHash(t *testing.T) {
	plain, prefix, hash, err := GenerateAPIKey("bm_live")
	if err != nil {
		t.Fatalf("GenerateAPIKey: %v", err)
	}
	if !strings.HasPrefix(plain, "bm_live_") {
		t.Fatalf("expected bm_live_ prefix, got %q", plain)
	}
	if !strings.HasPrefix(plain, prefix) {
		t.Fatalf("prefix %q is not a prefix of %q", prefix, plain)
	}
	if hash != HashToken(plain) {
		t.Fatalf("hash mismatch")
	}
}

func TestHandler_OrgAndAPIKeyLifecycle(t *testing.T) {
	repo := newFakeRepo()
	h := NewHandler(repo)
	ownerID := uuid.New()
	outsiderID := uuid.New()

	r := gin.New()
	r.POST("/orgs", func(c *gin.Context) { httpx.SetCallerID(c, ownerID); h.CreateOrg(c) })
	r.POST("/orgs/:orgID/keys", func(c *gin.Context) {
		if c.GetHeader("X-Actor") == "outsider" {
			httpx.SetCallerID(c, outsiderID)
		} else {
			httpx.SetCallerID(c, ownerID)
		}
		h.CreateAPIKey(c)
	})
	r.DELETE("/orgs/:orgID/keys/:keyID", func(c *gin.Context) { httpx.SetCallerID(c, ownerID); h.RevokeAPIKey(c) })

	// 1. Create org
	b, _ := json.Marshal(map[string]any{"name": "Acme Video", "slug": "acme-video"})
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/orgs", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("create org: got %d (%s)", w.Code, w.Body.String())
	}
	var org Org
	_ = json.Unmarshal(w.Body.Bytes(), &org)

	// 2. Outsider cannot create API key
	kb, _ := json.Marshal(map[string]any{"name": "ci", "scopes": []string{"ingest"}})
	w2 := httptest.NewRecorder()
	req2 := httptest.NewRequest("POST", "/orgs/"+org.ID.String()+"/keys", bytes.NewReader(kb))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Actor", "outsider")
	r.ServeHTTP(w2, req2)
	if w2.Code != http.StatusForbidden {
		t.Fatalf("outsider key create: got %d, want 403", w2.Code)
	}

	// 3. Owner creates key, then revokes it
	w3 := httptest.NewRecorder()
	req3 := httptest.NewRequest("POST", "/orgs/"+org.ID.String()+"/keys", bytes.NewReader(kb))
	req3.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w3, req3)
	if w3.Code != http.StatusCreated {
		t.Fatalf("owner key create: got %d (%s)", w3.Code, w3.Body.String())
	}
	var keyResp struct {
		Key    APIKey `json:"key"`
		Secret string `json:"secret"`
	}
	_ = json.Unmarshal(w3.Body.Bytes(), &keyResp)
	if !strings.HasPrefix(keyResp.Secret, "bm_live_") {
		t.Fatalf("expected secret token, got %q", keyResp.Secret)
	}

	w4 := httptest.NewRecorder()
	req4 := httptest.NewRequest("DELETE", "/orgs/"+org.ID.String()+"/keys/"+keyResp.Key.ID.String(), nil)
	r.ServeHTTP(w4, req4)
	if w4.Code != http.StatusOK {
		t.Fatalf("revoke key: got %d (%s)", w4.Code, w4.Body.String())
	}
}
func TestKeyAdminBoundary(t *testing.T) {
	owner, org := uuid.New(), uuid.New()
	repo := newFakeRepo()
	repo.members[org] = map[uuid.UUID]Role{owner: RoleOwner}
	for _, tc := range []struct {
		scope string
		bound uuid.UUID
		want  int
	}{
		{"ingest", org, 403}, {"admin", uuid.New(), 403}, {"admin", org, 200},
	} {
		r := gin.New()
		r.GET("/:orgID", func(c *gin.Context) {
			httpx.SetCallerID(c, owner)
			httpx.SetOrgID(c, tc.bound)
			httpx.SetScopes(c, []string{tc.scope})
			NewHandler(repo).ListAPIKeys(c)
		})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/"+org.String(), nil))
		if w.Code != tc.want {
			t.Errorf("%v got %d", tc, w.Code)
		}
	}
}
