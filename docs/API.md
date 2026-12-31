# Behemux HTTP API Reference

Base URL: `http://localhost:8080` (default)

## Authentication

See [playback sessions and authenticated HLS key delivery](ENCRYPTED_HLS.md#play-a-video) for protected streams.

Routes under `/api/v1` accept:
- **User JWT:** `Authorization: Bearer <jwt>` (or `bm_at` cookie for `GET` / `HEAD` HLS playback)
- **Scoped API Key:** `Authorization: Bearer bm_live_<secret>` (attaches `org_id` and `scopes` to the request)
- **Dev identity header:** `X-User-ID: <uuid>` (only when `ALLOW_DEV_IDENTITY_HEADER=true` and `APP_ENV=development`)

Worker gateway routes (`/workers/:id/*`, `/tasks/:id/*`) require a **Worker Token**:
- `Authorization: Bearer bm_wrk_<secret>`

### API key generation, storage & verification
- **Generation (`internal/tenancy/model.go`):** `24` random bytes (`192` bits) from `crypto/rand`, hex-encoded (`48` chars) and prefixed with `bm_live_` (org API keys) or `bm_wrk_` (worker tokens). A short `key_prefix` is kept for display/logs.
- **Storage (`api_keys`):** Plaintext is returned once at creation. Postgres stores only the `SHA-256` hex digest in `key_hash` (`UNIQUE`), plus `scopes`, `org_id`, `revoked_at`, and `last_used_at`. Fast SHA-256 is appropriate because keys are high-entropy random tokens (unlike human passwords) and allows a single indexed lookup.
- **Verification:** Middleware hashes the bearer token with `SHA-256` and matches `WHERE key_hash = $1 AND revoked_at IS NULL`, updating `last_used_at` and attaching `org_id` + `scopes`.
- Uploads require `ingest`, worker registration requires `worker`, and video status and playlists require `playback` for API keys. Only user identities may create organizations. Key management requires OWNER or ADMIN membership and, for API keys, admin scope bound to that same organization.
- Public API writes share a Redis limit of 240 requests per 60-second window per TCP peer IP. HTTP 429 includes Retry-After. A reverse proxy shares this budget across clients behind it. GET routes and worker-token endpoints are exempt. Writes continue if Redis fails.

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

```mermaid
sequenceDiagram
    participant C as Client
    participant A as cmd/api
    participant S3 as MinIO / S3
    participant DB as PostgreSQL
    participant D as cmd/dispatcher
    participant N as NATS JetStream
    participant T as cmd/agent

    C->>A: POST /api/v1/uploads
    A->>DB: Insert asset (PENDING_UPLOAD)
    A-->>C: 201 { asset_id, upload_url }
    C->>S3: PUT source video (presigned URL)
    C->>A: POST /api/v1/uploads/:id/complete
    A->>S3: Stat object (<= 500 MB)
    A->>DB: Commit PROBING, job, probe task and outbox
    A-->>C: 200 { status: "queued" }

    D->>DB: Poll outbox (SKIP LOCKED)
    D->>N: Publish behemux.events.task.available
    N->>A: Wake a waiting agent
    T->>A: Claim work, renew lease and report probe
    A->>DB: Queue renditions and poster
    T->>S3: Read input and upload attempt outputs
    T->>A: Complete with attempt number
    A->>S3: Verify outputs and publish master
    A->>DB: Commit READY

    C->>A: GET /api/v1/videos/:id/master.m3u8
    A-->>C: master.m3u8 and playback cookie when protected
    C->>A: GET /api/v1/videos/:id/variants/:rung/index.m3u8
    A-->>C: Rewritten playlist (10m presigned GET segment URLs)
    opt AES-128 enabled
        C->>A: GET relative key URI with session and authentication
        A-->>C: 16-byte key (private, no-store)
    end
    C->>S3: GET .ts segments using signed URLs only
```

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
Checks the object's size and creates a job once. Agent mode starts with a PROBE task. Repeating completion cannot move a READY asset back to PROBING.

### `GET /api/v1/videos/:id`

Returns `asset_id`, `status`, and `progress` from 0 to 1. A READY video includes `master_url`. Progress advances by completed tasks. Invalid probes end in REJECTED and exhausted required work ends in FAILED. Organization API keys can access their own organization's assets. Personal tokens must belong to the owner.

### `GET /api/v1/videos/:id/master.m3u8` *(Auth required)*
Returns the rewritten HLS master playlist (`Cache-Control: no-store`) pointing variants to `variants/<rung>/index.m3u8`.

### `GET /api/v1/videos/:id/variants/:rung/index.m3u8` *(Auth required)*
Returns the variant playlist with 10-minute signed storage URLs and `Cache-Control: no-store`. In protected mode, retain the cookie from the master or session endpoint and send it alongside normal authentication.

### Protected playback

| Request under `/api/v1/videos/:id/` | Result |
|---|---|
| `POST playback-sessions` | Creates or renews a 15-minute session. Send a bearer credential. A 201 response includes `master_url`, `expires_in` and a video-scoped `bm_playback` cookie. |
| `GET variants/:rung/keys/:key` | Returns 16 binary bytes for the winning rendition. Resolve the relative URI from the variant. Send both the session cookie and the same playback identity. |

A missing or expired session returns 401. Renew it and reload the variant to refresh storage signatures. Insufficient playback scope returns 403. An unknown rendition, wrong key identifier or inaccessible asset returns 404. Never send Behemux credentials to the storage origin.

---

## Worker Gateway

```mermaid
sequenceDiagram
    participant W as behemux-agent (cmd/agent)
    participant A as cmd/api
    participant S3 as MinIO / S3

    W->>A: POST /api/v1/workers/register (JWT or worker API key)
    A-->>W: worker_id + bm_wrk_ token

    loop Long poll for work
        W->>A: POST /api/v1/workers/:id/claim?wait=1 (bm_wrk_)
        A-->>W: task + presigned input_url + lease_ttl
        W->>S3: GET source (presigned input_url)
        Note over W: Run ffprobe / FFmpeg locally

        par During encode
            W->>A: POST /api/v1/tasks/:id/heartbeat
            alt Lease valid
                A-->>W: 200 OK (lease extended)
            else Lease reclaimed
                A-->>W: 409 TASK_STOLEN (abort encode)
            end
        end

        W->>A: POST /api/v1/tasks/:id/presign-upload
        A-->>W: 15m presigned PUT URLs
        W->>S3: PUT outputs (segments, index.m3u8, poster.webp)
        W->>A: POST /api/v1/tasks/:id/complete (or /fail)
        A-->>W: { ready_to_assemble }
    end
```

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
Returns `task`, `input_url` and `lease_ttl` in seconds. Add `?wait=1` to wait up to 20 seconds on an empty queue. An empty result contains `{"task":null}`. Include the integer `task.attempt` as `attempt` in every request below. Expired, replaced or mismatched attempts receive `409 TASK_STOLEN`.

### `POST /api/v1/tasks/:id/presign-upload` *(Worker token + active task lease)*
Issues 15-minute presigned PUT URLs for a list of generated output filenames (`index.m3u8`, `seg_00000.ts`, `poster.webp`). Rejects unsafe filenames (`400`) or stolen leases (`409 TASK_STOLEN`).

### `POST /api/v1/tasks/:id/heartbeat` *(Worker token + active task lease)*
Extends the task lease and records `progress` (`0..1`) and `speed`. Returns `409 TASK_STOLEN` if the lease was reclaimed.

### `POST /api/v1/tasks/:id/complete` *(Worker token + active task lease)*
Send `{"attempt":1,"result":null}` for completed encodes and posters. For probes, replace `null` with the ffprobe JSON object. The API verifies output before success. It returns `409 OUTPUT_INCOMPLETE` for missing files, `status: rejected` for invalid media, or `status: succeeded` with `ready_to_assemble` when finalization is scheduled.

### `POST /api/v1/tasks/:id/fail` *(Worker token + active task lease)*
Records task failure (`reason`, `retryable`). Retryable tasks return to `QUEUED` until the attempt limit (four by default).

## Operator metrics

`GET /metrics` is mounted outside `/api/v1` only when the API has a dedicated `METRICS_TOKEN`. Authenticate with `Authorization: Bearer <metrics-token>`. It returns a Prometheus text snapshot of all tenants, HTTP 401 for invalid credentials or HTTP 503 when the database snapshot fails. See [metric definitions and measurement windows](OBSERVABILITY.md).
