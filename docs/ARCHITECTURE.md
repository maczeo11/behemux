# Behemux infrastructure and delivery guarantees

PostgreSQL decides which work exists and who can complete it. JetStream delivers committed events to subscribers. S3 holds the media. A broker acknowledgment for an upload means the subscriber has handled the upload event. Encoding can take hours after that acknowledgment.

## Current ownership

| Component | Responsibility | Boundary |
|---|---|---|
| Caddy | Terminate HTTPS and proxy requests to the API on a Linux host | Optional edge service, deployed separately |
| Go API (Gin) | Authenticate callers, manage organizations and keys, issue signed URLs, verify uploads, rewrite playlists and serve the HTTP worker gateway | Agents receive scoped URLs and worker tokens. Tenant checks are still being completed |
| PostgreSQL | Persist assets, memberships, jobs, tasks, leases, attempts and the outbox | Authority for ownership and status. Keep media bytes in object storage |
| Embedded migrations and cmd/migrate | Version and apply the PostgreSQL schema | Run before binaries that require new tables or constraints |
| PgBouncer | Pool database connections when configured in the DSN | Controls connection pressure. Query volume and lock contention still need measurement |
| Redis | Provisioned in Compose for planned shared rate limiting | No active limiter or in-memory fallback yet. Never depend on it for job recovery |
| MinIO or S3 | Store original objects, renditions, HLS manifests, segments and posters | MinIO Client bootstraps local storage. PostgreSQL records which output is ready |
| Transactional outbox | Commit event intent alongside the asset or job change | An unpublished row survives a dispatcher outage |
| cmd/dispatcher | Read pending rows, publish with the event UUID as MsgID, then record publication after broker confirmation | Publication confirms broker acceptance only |
| NATS JetStream | Retain events and track durable subscriber progress | No direct agent subscriptions or task ownership today |
| cmd/transcoder | Consume upload events, enqueue jobs and run the direct PostgreSQL/S3 worker pool | Optional direct mode. Agent jobs are excluded from direct claims |
| Scheduler inside the API | Register workers, apply placement rules, claim tasks and renew leases in PostgreSQL | Handles probe fan-out, expired leases and master assembly |
| cmd/agent | Poll over HTTP, execute one claimed task at a time, transfer objects via signed URLs and report results | Uses the worker API for claims and completion |
| ffprobe and FFmpeg | Inspect media, then encode renditions or extract posters | Go selects the ladder and coordinates HLS output |
| Docker Compose, Make and Go tests | Start local dependencies, run binaries and exercise code | The local Compose stack is a single-host development setup |

## What happens after upload

The [distributed pipeline](AGENT_PIPELINE.md) creates the job, initial probe and outbox entries in one transaction. The dispatcher publishes task notifications to each API gateway. Waiting agents claim eligible database rows. The API validates probes, fans out tasks and publishes the HLS master after all required outputs are verified.

For direct mode the API creates a job without child tasks. The optional durable upload consumer can repeat the enqueue safely. Existing jobs retain their execution mode.

## JetStream delivery contract

The dispatcher owns stream configuration. The transcoder owns the durable upload subscription. Both restart failed sessions with backoff. A claim expires after 60 seconds, and up to eight publications run concurrently within a 30-second batch deadline. Consumers must tolerate duplicates and out-of-order events.

The upload consumer acknowledges a successful database write. Invalid envelopes and repeated failures go to PostgreSQL's `event_quarantine` before terminal acknowledgment. Retention limits still apply to unread events. See the [code walkthrough and operations guide](JETSTREAM.md) for migration, configuration, tests and recovery.

## Pipeline telemetry

[Migration 0012](../migrations/0012_pipeline_metrics.up.sql) records each worker lease in PostgreSQL. The API exposes a [protected fleet snapshot](OBSERVABILITY.md) with no per-user or per-worker labels. Prometheus can scrape it without access to the database or broker.

## Worker scaling

Each API replica listens for fresh notifications. An agent waits up to 20 seconds per empty claim. Benchmark idle connections, tenant lock contention and claim latency before sizing a fleet. Scale workers using eligible queued work and queue age. Event backlog measures subscriber lag and can be high even when no additional encoders are needed.

See the NATS guides to [JetStream storage](https://docs.nats.io/running-a-nats-service/configuration/resource_management), [deduplication and acknowledgments](https://docs.nats.io/using-nats/developer/develop_jetstream/model_deep_dive) and [clustering](https://docs.nats.io/running-a-nats-service/configuration/clustering/jetstream_clustering).
