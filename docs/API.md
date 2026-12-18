# Behemux HTTP API Reference

Base URL: `http://localhost:8080` (default)

## Authentication

Routes under `/api/v1` accept:
- **User JWT:** `Authorization: Bearer <jwt>` (or `bm_at` cookie for `GET` / `HEAD` HLS playback)
- **Scoped API Key:** `Authorization: Bearer bm_live_<secret>` (attaches `org_id` and `scopes` to the request)
- **Dev identity header:** `X-User-ID: <uuid>` (only when `ALLOW_DEV_IDENTITY_HEADER=true` and `APP_ENV=development`)

Worker gateway routes (`/workers/:id/*`, `/tasks/:id/*`) require a **Worker Token**:
- `Authorization: Bearer bm_wrk_<secret>`

Error responses use a uniform JSON envelope:
```json
{
  "error": {
    "code": "INVALID_PURPOSE",
    "message": "purpose must be one of CLIP, VOD"
  }
}
```

---

## Health

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health/live` | Public | Liveness probe (`status`, `version`) |
| `GET` | `/health/ready` | Public | Checks Postgres (`503` if down) and Redis (`degraded` if unreachable) |

---

## Auth & Tenancy

### `POST /api/v1/auth/demo`
Enabled when `DEMO_LOGIN_ENABLED=true`. Issues a 7-day JWT for fixed demo accounts (`"developer"` or `"viewer"`).

```json
{ "account": "developer" }
```

### `POST /api/v1/auth/firebase`
Enabled when `FIREBASE_PROJECT_ID` is set. Exchanges a verified Firebase ID token for a Behemux JWT.

```json
{ "id_token": "<firebase-id-token>", "role": "DEVELOPER" }
```

### `POST /api/v1/orgs` *(Auth required)*
Creates an organization and assigns the caller as `OWNER`.

```json
{
  "name": "Acme Video",
  "slug": "acme-video",
  "max_concurrent_tasks": 8
}
```

### `POST /api/v1/orgs/:orgID/keys` *(Org OWNER/ADMIN)*
Creates a scoped API key. Valid scopes: `ingest`, `playback`, `worker`, `admin` (defaults to `["ingest","playback"]`). Returns the plaintext `secret` once.

```json
{
  "name": "azure-workers",
  "scopes": ["worker"]
}
```

### `GET /api/v1/orgs/:orgID/keys` *(Org OWNER/ADMIN)*
Lists active and revoked API keys (without hashes or secrets).

### `DELETE /api/v1/orgs/:orgID/keys/:keyID` *(Org OWNER/ADMIN)*
Revokes an API key.

---

## Media Ingest & HLS Playback

### `POST /api/v1/uploads` *(Auth required)*
Creates a `PENDING_UPLOAD` asset and returns a 15-minute presigned S3 PUT URL.
- Allowed `content_type`: `video/mp4`, `video/quicktime`, `video/webm`, `video/x-matroska`
- `size_bytes`: optional; max `500 MB`
- `purpose`: `VOD` (default, max 1 hr) or `CLIP` (max 5 min)

```json
{
  "content_type": "video/mp4",
  "purpose": "VOD",
  "size_bytes": 12582912
}
```

Response (`201`):
```json
{
  "asset_id": "uuid",
  "upload_url": "https://..."
}
```

### `POST /api/v1/uploads/:id/complete` *(Asset owner)*
Verifies the object exists in S3 (`<= 500 MB`), marks the asset `UPLOADED`, writes a `media.uploaded` outbox event, and enqueues a transcode job.

### `GET /api/v1/videos/:id/master.m3u8` *(Auth required)*
Returns the rewritten HLS master playlist (`Cache-Control: no-store`) pointing variants to `variants/<rung>/index.m3u8`.

### `GET /api/v1/videos/:id/variants/:rung/index.m3u8` *(Auth required)*
Returns the variant playlist (`Cache-Control: no-store`) with `.ts` segment lines rewritten to 10-minute presigned GET URLs.

---

## Worker Gateway

### `POST /api/v1/workers/register` *(User JWT or `worker`-scoped API key)*
Registers a BYO worker node and returns its one-time `bm_wrk_` bearer token.

```json
{
  "name": "azure-arm-1",
  "arch": "arm64",
  "cpu_cores": 2,
  "ram_mb": 2048,
  "free_ram_mb": 1536,
  "free_disk_mb": 10240,
  "encoders": ["libx264"],
  "max_concurrency": 1,
  "cost_tier": "local"
}
```

### `POST /api/v1/workers/:id/heartbeat` *(Worker token)*
Updates `free_ram_mb`, `free_disk_mb`, `active_tasks`, and `status` (`ONLINE` / `DRAINING` / `OFFLINE`).

### `POST /api/v1/workers/:id/claim` *(Worker token)*
Claims the next eligible task matching worker RAM, arch, and tenant fairness constraints, returning `task`, a presigned `input_url`, and `lease_ttl`.

### `POST /api/v1/tasks/:id/presign-upload` *(Worker token + active task lease)*
Issues 15-minute presigned PUT URLs for a list of generated output filenames (`index.m3u8`, `seg_00000.ts`, `poster.webp`). Rejects unsafe filenames (`400`) or stolen leases (`409 TASK_STOLEN`).

### `POST /api/v1/tasks/:id/heartbeat` *(Worker token + active task lease)*
Extends the task lease and records `progress` (`0..1`) and `speed`. Returns `409 TASK_STOLEN` if the lease was reclaimed.

### `POST /api/v1/tasks/:id/complete` *(Worker token + active task lease)*
Marks the task `SUCCEEDED` and returns `ready_to_assemble: true` when all `ENCODE_RUNG` tasks for the parent job have succeeded.

### `POST /api/v1/tasks/:id/fail` *(Worker token + active task lease)*
Records task failure (`reason`, `retryable`). Retryable tasks return to `QUEUED`.
