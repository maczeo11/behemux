# Behemux

[![CI](https://github.com/maczeo11/behemux/actions/workflows/ci.yml/badge.svg)](https://github.com/maczeo11/behemux/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Self-hosted video processing and ABR transcoding service in Go, built with PostgreSQL, Redis, NATS JetStream, MinIO/S3, and FFmpeg.

[Infrastructure roles, JetStream reliability review and scaling plan](docs/ARCHITECTURE.md)

[Database relationship map and migration walkthrough](docs/DATABASE.md)

[Distributed agent walkthrough and recovery tests](docs/AGENT_PIPELINE.md)

[Pipeline metrics and benchmark guide](docs/OBSERVABILITY.md) · [Interactive benchmark report](docs/benchmarks/pipeline.html)

## How it works

Five binaries share a common `internal/` codebase:

- **`api`** — HTTP server handling auth, organizations/API keys, presigned uploads, HLS playback playlists, and worker gateway endpoints
- **`agent`** — Standalone worker (`behemux-agent`) that registers over HTTP, probes host CPU/arch/encoders, and runs FFmpeg using presigned URLs without holding DB or S3 credentials
- **`dispatcher`** — Polls the Postgres `outbox` table (`SKIP LOCKED`) and publishes events to a standalone NATS JetStream server (`behemux.events.>`)
- **`transcoder`** — Monolithic NATS JetStream consumer + FFmpeg worker pool (direct DB/S3 mode)
- **`migrate`** — Applies embedded SQL migrations (`migrations/0001`–`0012`)

```mermaid
flowchart LR
    Client["Client"]
    API["cmd/api (Gin)<br/>uploads, HLS, worker gateway"]
    PG[("PostgreSQL<br/>assets, jobs, tasks, outbox")]
    S3[("MinIO / S3<br/>(private bucket)")]
    Disp["cmd/dispatcher"]
    NATS[["NATS JetStream<br/>(BEHEMUX_EVENTS)"]]
    Trans["cmd/transcoder<br/>(FFmpeg, monolithic path)"]
    Agent["behemux-agent (cmd/agent)<br/>FFmpeg, no DB/S3 creds"]

    Client -- "REST / HLS playlists" --> API
    Client -- "presigned PUT / GET" --> S3

    API -- "asset + job + probe + outbox" --> PG
    API -- "Stat / presign / read m3u8" --> S3

    PG -- "outbox (SKIP LOCKED)" --> Disp
    Disp -- "publish (MsgID dedup)" --> NATS
    NATS -- "task.available" --> API
    NATS -- "optional direct consumer" --> Trans
    Trans -- "read / write media" --> S3
    Trans -- "job status" --> PG

    Agent -- "HTTP (bm_wrk_)<br/>register / claim / heartbeat" --> API
    Agent -- "presigned GET / PUT" --> S3
```

> New uploads default to `TRANSCODE_MODE=agent`. Run the API, dispatcher and HTTP agents. Set `TRANSCODE_MODE=direct` on the API to schedule new jobs for `cmd/transcoder`. Upgrade old agents and direct workers before enabling distributed uploads.

## What's interesting about it

- **Video bytes never touch the Go API.** Uploads use presigned S3 PUT URLs (`500 MB` cap verified server-side via `Stat`). HLS playlists (`/videos/:id/master.m3u8` and `variants/:rung/index.m3u8`) stay behind auth with `Cache-Control: no-store`, rewriting segment filenames into 10-minute presigned GET URLs.
- **GOP-aligned ABR transcoding (`internal/media/transcode`).** Inputs are validated with `ffprobe` (codec allowlist, rotation-aware display dimensions, container/MIME check), encoded downward only (`LadderFor` never upscales), rounded to even widths (`force_divisible_by=2`), and pinned to `24 fps`, `48`-frame GOP, `-sc_threshold 0`, and `6s` independent segments. `master.m3u8` uploads last as an atomic commit.
- **Input-scoped FFmpeg protocol whitelist.** `whitelist.go` restricts `-protocol_whitelist` to the exact transport of the presigned input URL (`https,tls,tcp` in prod, never plain `http`), blocking playlist SSRF toward cloud metadata endpoints.
- **Lease-fenced job claiming.** Both `transcode_jobs` and rung-level `transcode_tasks` claim work via `FOR UPDATE SKIP LOCKED` with lease timeouts and `worker_id` fencing on heartbeats and completion.
- **Resource-aware placement (`internal/scheduler`).** Workers advertise `arch` (`arm64`/`amd64`), free RAM/disk, and encoders; `ClaimTask` filters by RAM and org isolation while enforcing live worker and organization limits and preferring matching architecture.
- **Standalone NATS JetStream (not embedded).** `nats-server` runs as its own lightweight container/process so `cmd/api` stays stateless and restartable without touching broker state. Outbox events publish with `MsgID` deduplication (`jetstream.WithMsgID`).

## Scope & scaling model

Behemux targets small teams that want simple HLS video processing (MPEG-TS today; no DASH/CMAF yet) without operating heavy infra on day one:

| Stage | Setup | What changes |
|---|---|---|
| **1. Single box** | `postgres` + `nats` + MinIO/S3 + `api` + `dispatcher` + 1 `behemux-agent` | `docker compose up` — no K8s or PgBouncer required; Redis limits API writes |
| **2. Bring-your-own VMs** | Same control plane + `behemux-agent` on extra ARM64/AMD64 Linux VMs | Set `BEHEMUX_API_URL` + `BEHEMUX_API_KEY`; agents auto-register over HTTP and use presigned URLs only |
| **3. Autoscaled pods** | Same `behemux-agent` image in `k3s` + KEDA `ScaledJob`, Azure Container Apps Jobs, or Fly Machines | KEDA reads Postgres `QUEUED` task counts (it does not replace Postgres or NATS) and scales worker pods `0 → N → 0` |

**Not built for:** multi-region ingest, GPU/ASIC fleet scheduling, frame-level chunked encoding, live streaming, or DRM. Outputs are standard HLS in S3-compatible storage and events flow through standalone NATS JetStream, so teams can migrate out cleanly if they outgrow it.

## Observability

Apply migration 0012 and set a dedicated `METRICS_TOKEN` on the API to enable the Prometheus endpoint at `GET /metrics`. The [scrape example](deploy/prometheus.yml) targets one API replica for the entire fleet. Metrics cover queue age, first-claim latency, live worker slots, job throughput and recovery after lease expiry.

## Reliability model

[JetStream walkthrough, upgrade guide and failover lab](docs/JETSTREAM.md). Before recreating an existing NATS container, back up its store and verify the mounted data path. Apply migration 0010 before starting the new dispatcher.

- **Upload → event delivery (`outbox`):** `MarkUploaded` commits the asset state, job, initial agent task and outbox events together. `cmd/dispatcher` publishes it to NATS JetStream with `MsgID` deduplication, and marks the row published after broker confirmation. Failed enqueues retry with backoff. Invalid or repeatedly failing messages are saved in PostgreSQL before terminal acknowledgment.
- **Bad/abandoned uploads:** Uploads failing before `/complete` stay `PENDING_UPLOAD` and never trigger workers. `Stat` rejects missing or `> 500 MB` objects before writing `outbox`. Corrupt/spoofed files are rejected during the cheap `PROBE` step before heavy encodes fan out.
- **Mid-transcode failure takeover (leases):** `outbox` does not restart in-flight encodes. Instead, `transcode_tasks` / `transcode_jobs` use `FOR UPDATE SKIP LOCKED` with `lease_expires_at` timeouts; another worker can reclaim expired work. Agent claims exclude expired leases from quotas. Task writes require the winning worker ID and attempt.

## Roadmap

- [x] **Milestone 1 — Controls**. Organization-bound admin keys, shared Redis write limits and an optional PgBouncer profile.
- [x] **Milestone 2 — Distributed HLS**. Upload, probe, parallel rendition tasks, recoverable assembly, video status and authenticated playback. Direct mode remains available for compatibility.
- [x] **Milestone 3 — Worker lifecycle and CI**. Bounded SIGTERM drain, Linux memory telemetry, idle exit, stale worker cleanup, multi-architecture Dockerfile, ARM64 cross-build and integration tests with PostgreSQL, Redis, MinIO and JetStream.
- [ ] **Milestone 4 — VM benchmarks:** deploy across ARM64/AMD64 Azure VMs and record measured encode times, failover reclaim latency, and RAM footprint.

## Running locally

Requires Go 1.26.12 or newer, Docker, and FFmpeg/ffprobe. Use the latest security patch for your Go release series. Run each service in a separate terminal. Use upload and worker keys from the same organization. Agents read exported environment variables.

```bash
cp .env.example .env
make up              # postgres, redis, nats, minio
make migrate         # apply schema (0001-0012)

make run-api
make run-dispatcher
make run-agent       # export BEHEMUX_API_URL and BEHEMUX_API_KEY first
```

## Agent lifecycle

Run `go run ./cmd/agent --idle-exit=10m --drain-timeout=2m` to stop after ten minutes without a claim. Idle exit defaults to disabled. SIGTERM stops polling and allows an active task up to two minutes by default. Allow another three seconds for the final offline heartbeat. The API marks workers offline after 45 seconds without a heartbeat on a five-second maintenance tick. Task ownership still follows the lease.

Linux reports available memory from /proc/meminfo capped by cgroup v2 headroom. Other systems use the configured code defaults. Build with `docker buildx build --platform linux/amd64,linux/arm64 .`. The non-root image defaults to the agent and includes all five commands and FFmpeg. Enable optional pooling with `docker compose -f deploy/docker-compose.yml --profile pool up -d pgbouncer` and select port 6432 in the DSN.

## Make targets

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop local infra containers |
| `make nuke` | Stop containers and delete volumes |
| `make migrate` / `make migrate-down` | Apply / roll back SQL migrations |
| `make run-api` | Start HTTP API on `:8080` |
| `make run-agent` | Start decoupled BYO worker (`cmd/agent`) |
| `make run-dispatcher` | Start outbox → NATS JetStream publisher |
| `make run-transcoder` | Start monolithic NATS JetStream + FFmpeg worker pool |
| `make test` | Run unit tests (`go test ./... -short`) |
| `make test-race` | Run unit tests with `-race` via Docker |
| `make bench-pipeline` | Compare one, two and four agents with the same four-video burst |
| `make bench-dispatch` | Repeat at two agents with a 250 ms dispatcher interval |
| `make bench-recovery` | Measure an abandoned rendition using a real 60-second lease |
| `make test-int` | Run integration tests (migrated test PostgreSQL, `nats-server`, `ffmpeg` and `ffprobe` on PATH) |
| `make lint` | Run `golangci-lint` |
| `make vuln` | Check Go call paths including tests built with the integration tag |
| `make sample` | Run a local ABR HLS transcode on `testdata/sample_360p.mp4` |

API endpoints are documented in [docs/API.md](docs/API.md).

## Go vulnerability checks

The CI security job runs `make vuln` on pushes and pull requests to main. Without Make, use `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test -tags=integration ./...`. This analyzes code without starting the integration services. The scanner version is pinned separately from application dependencies and queries the current [Go vulnerability database](https://vuln.go.dev/).

When a finding blocks the build, follow the reported call path and compare **Found in** with **Fixed in**. Update the affected module or the Go toolchain for standard library findings. Run `go mod tidy`, `make vuln` and the tests again. Module-only warnings can refer to packages the program never uses. The default scan blocks on reachable findings or scanner errors. Results depend on the Go version, build tags, OS and architecture.

## Project layout

```text
cmd/
  api/             HTTP server + worker gateway
  agent/           Decoupled BYO worker (presigned URLs only)
  dispatcher/      Outbox -> NATS JetStream publisher
  transcoder/      Monolithic NATS JetStream + FFmpeg worker pool
  migrate/         Embedded SQL migration runner
internal/
  tenancy/         Organizations, memberships, scoped API keys
  scheduler/       Worker registry, placement scoring, task leasing
  media/           Uploads, job queue, NATS JetStream consumer, HLS playback
    transcode/     ffprobe validation, ABR ladder, FFmpeg runner, whitelist
  outbox/          SKIP LOCKED outbox dispatcher
  platform/        Config, errors, logging, S3, postgres
migrations/        Embedded SQL migrations (0001-0012)
deploy/            Docker Compose + Caddyfile
scripts/           FFmpeg smoke test helper
testdata/          Sample MP4 fixture
```

## License

[Apache-2.0](LICENSE)
