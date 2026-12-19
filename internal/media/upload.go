package media

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/maczeo11/behemux/internal/media/transcode"
	"github.com/maczeo11/behemux/internal/platform/errs"
	"github.com/maczeo11/behemux/internal/platform/objectstore"
)

// Asset is the subset of media_assets the upload flow touches.
type Asset struct {
	OrgID       *uuid.UUID
	ID          uuid.UUID
	OwnerID     uuid.UUID
	Purpose     transcode.Purpose
	StorageKey  string
	ContentType string
	Status      string
	SizeBytes   int64
}

// UploadStore owns media_assets rows and hands out presigned URLs.
type UploadStore struct {
	pool   *pgxpool.Pool
	obj    *objectstore.Store
	direct bool
}

func NewUploadStore(pool *pgxpool.Pool, obj *objectstore.Store) *UploadStore {
	return &UploadStore{pool: pool, obj: obj}
}

// UseDirect selects the legacy worker pool for new uploads.
func (s *UploadStore) UseDirect() { s.direct = true }

// CreateAsset inserts a PENDING_UPLOAD row.
func (s *UploadStore) CreateAsset(ctx context.Context, ownerID uuid.UUID, orgID *uuid.UUID, purpose transcode.Purpose, contentType string) (*Asset, error) {
	id := uuid.New()
	key := fmt.Sprintf("uploads/%s/%s", ownerID, id.String())
	_, err := s.pool.Exec(ctx, `
		INSERT INTO media_assets (id, owner_id, org_id, purpose, storage_key, content_type, status)
		VALUES ($1,$2,$3,$4,$5,$6,'PENDING_UPLOAD')`,
		id, ownerID, orgID, string(purpose), key, contentType)
	if err != nil {
		return nil, err
	}
	return &Asset{ID: id, OwnerID: ownerID, OrgID: orgID, Purpose: purpose, StorageKey: key, ContentType: contentType, Status: "PENDING_UPLOAD"}, nil
}

// Get returns one asset row.
func (s *UploadStore) Get(ctx context.Context, id uuid.UUID) (*Asset, error) {
	var a Asset
	err := s.pool.QueryRow(ctx, `
		SELECT id, owner_id, org_id, purpose, storage_key, content_type, status, COALESCE(size_bytes,0)
		  FROM media_assets WHERE id = $1`, id).
		Scan(&a.ID, &a.OwnerID, &a.OrgID, &a.Purpose, &a.StorageKey, &a.ContentType, &a.Status, &a.SizeBytes)
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// PresignPut signs a PUT URL for direct-to-S3 uploads.
func (s *UploadStore) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, error) {
	return s.obj.PresignedPut(ctx, key, ttl)
}

// PlaybackAsset is the subset of media_assets the playback flow touches.
type PlaybackAsset struct {
	OwnerID         uuid.UUID
	OrgID           *uuid.UUID
	Progress        float64
	ID              uuid.UUID
	Status          string
	MasterKey       string
	PipelineVersion int
	Rungs           []PlaybackRung
}

// PlaybackRung is one decoded entry of the renditions JSONB column.
type PlaybackRung struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// GetPlaybackAsset returns one asset with its rendition list for playback.
func (s *UploadStore) GetPlaybackAsset(ctx context.Context, id uuid.UUID) (*PlaybackAsset, error) {
	var a PlaybackAsset
	var masterKey *string
	var renditions []byte
	err := s.pool.QueryRow(ctx, `
		SELECT a.id,a.owner_id,a.org_id,COALESCE(j.progress,0),a.status,a.master_key,
		       a.pipeline_version,COALESCE(a.renditions,'[]'::jsonb)
		  FROM media_assets a
		  LEFT JOIN transcode_jobs j ON j.asset_id=a.id AND j.pipeline_version=a.pipeline_version
		 WHERE a.id=$1`, id).
		Scan(&a.ID, &a.OwnerID, &a.OrgID, &a.Progress, &a.Status, &masterKey, &a.PipelineVersion, &renditions)
	if err != nil {
		return nil, err
	}
	if masterKey != nil {
		a.MasterKey = *masterKey
	}
	if err := json.Unmarshal(renditions, &a.Rungs); err != nil {
		return nil, fmt.Errorf("decode renditions for asset %s: %w", id, err)
	}
	return &a, nil
}

// GetObject fetches a private object (used for playlists, never segments).
func (s *UploadStore) GetObject(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.obj == nil {
		return nil, fmt.Errorf("object store not configured")
	}
	return s.obj.Get(ctx, key)
}

// PresignPublicGet signs a browser-reachable GET for a private object.
func (s *UploadStore) PresignPublicGet(ctx context.Context, key string, ttl time.Duration) (string, error) {
	if s.obj == nil {
		return "", fmt.Errorf("object store not configured")
	}
	return s.obj.PresignedGetPublic(ctx, key, ttl)
}

// MarkUploaded verifies the object exists and flips the row to UPLOADED.
func (s *UploadStore) MarkUploaded(ctx context.Context, assetID uuid.UUID) error {
	a, err := s.Get(ctx, assetID)
	if err != nil {
		return err
	}
	if a.Status != "PENDING_UPLOAD" {
		return nil
	}
	sz, _, err := s.obj.Stat(ctx, a.StorageKey)
	if err != nil {
		return fmt.Errorf("stat uploaded object: %w", err)
	}
	if sz <= 0 {
		return errs.Invalid("INVALID_SIZE", "empty object")
	}
	if sz > MaxUploadBytes {
		return errs.Invalid("FILE_TOO_LARGE", "uploaded object exceeds 500MB")
	}
	return s.inTx(ctx, func(tx pgx.Tx) error {
		mode, status := "agent", "PROBING"
		if s.direct {
			mode, status = "direct", "UPLOADED"
		}
		tag, err := tx.Exec(ctx, `UPDATE media_assets SET status=$2,size_bytes=$3 WHERE id=$1 AND status='PENDING_UPLOAD'`, assetID, status, sz)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		jobID := uuid.New()
		if _, err = tx.Exec(ctx, `INSERT INTO transcode_jobs(id,asset_id,execution_mode) VALUES($1,$2,$3)`, jobID, assetID, mode); err != nil {
			return err
		}
		if !s.direct {
			if _, err = tx.Exec(ctx, `INSERT INTO transcode_tasks(id,job_id,asset_id,org_id,task_type) VALUES(gen_random_uuid(),$1,$2,$3,'PROBE')`, jobID, assetID, a.OrgID); err != nil {
				return err
			}
		}
		return insertOutbox(ctx, tx, "media.uploaded", assetID, map[string]any{
			"asset_id": assetID,
		})
	})
}

// inTx runs fn in one transaction.
func (s *UploadStore) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}
