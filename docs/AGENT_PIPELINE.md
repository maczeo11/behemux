# From an upload to a playable video

Follow one six-second clip through Behemux. The included [360p fixture](../testdata/sample_360p.mp4) produces two HLS renditions. A rendition is the same video encoded at one resolution. The master playlist tells the player which renditions it can choose.

## Run the example

Start with a disposable database. For an existing installation, back up the NATS store before changing its directory and review [the upgrade notes](JETSTREAM.md). Stop old direct workers before switching the API because their old claim query cannot distinguish agent jobs. Apply migration 0011, upgrade the API, dispatcher and agents together, then start the updated binaries. Re-register old personal workers so they have an owner. Existing jobs stay in direct mode. Keep an updated direct worker running until those jobs drain.

1. Set the database, S3 and authentication settings in `.env` and select `TRANSCODE_MODE=agent` (the default). Run `make up` for local dependencies and `make migrate` for PostgreSQL. Use separate terminals for `make run-dispatcher` and `make run-api`.
2. Use the [organization endpoints](API.md) to create a key with `worker` scope and a separate key with `ingest` and `playback` in the same organization. Personal uploads instead require an agent registered with the same user's token. S3_PUBLIC_ENDPOINT must be reachable from agents and players.
3. Export BEHEMUX_API_KEY in the agent shell. The agent reads process environment variables directly. Install FFmpeg with libx264 and WebP support plus ffprobe on each agent machine. For a second worker, repeat registration on another machine using the worker key. Give each process its own worker identity.

```powershell
$env:BEHEMUX_API_URL = 'http://localhost:8080'
# BEHEMUX_API_KEY holds the worker key.
go run ./cmd/agent
```

4. In a separate PowerShell session, set BEHEMUX_MEDIA_KEY to the media key and run from the repository root.

```powershell
$api = 'http://localhost:8080/api/v1'
$headers = @{ Authorization = "Bearer $env:BEHEMUX_MEDIA_KEY" }
$upload = Invoke-RestMethod -Method Post -Uri "$api/uploads" -Headers $headers -ContentType 'application/json' -Body '{"content_type":"video/mp4"}'
Invoke-WebRequest -Method Put -Uri $upload.upload_url -InFile 'testdata/sample_360p.mp4' -ContentType 'video/mp4'
$id = $upload.asset_id
Invoke-RestMethod -Method Post -Uri "$api/uploads/$id/complete" -Headers $headers
$deadline = (Get-Date).AddMinutes(3)
do {
    Start-Sleep -Seconds 2
    $video = Invoke-RestMethod -Uri "$api/videos/$id" -Headers $headers
    $video
} until ($video.status -in 'READY','FAILED','REJECTED' -or (Get-Date) -gt $deadline)
if ($video.status -eq 'READY') {
    (Invoke-WebRequest -Uri "$api/videos/$id/master.m3u8" -Headers $headers).Content
}
```

The player must authenticate requests for both master and variant playlists. Segment URLs are already signed. Keep the media key out of public frontend code and never forward the API Authorization header to object storage.

## Read the pipeline in five steps

```mermaid
flowchart TD
    U[Complete upload] --> P[PROBE]
    P -->|Invalid| X[REJECTED]
    P -->|640 x 360| A[360p encode]
    P --> B[240p encode]
    P --> C[Poster]
    A --> D[API assembles master]
    B --> D
    C -->|Success or terminal failure| D
    D --> R[READY]
    R --> M[Authenticated master and variants]
    M --> S[Signed segment GETs]
```

### 1. Who remembers the work?

[MarkUploaded](../internal/media/upload.go) checks the object size before opening the write transaction. The conditional update only admits an asset in PENDING_UPLOAD. That transaction also inserts the parent job, probe task and upload event. [Migration 0011](../migrations/0011_agent_pipeline.up.sql) adds a trigger that writes an outbox row whenever a task enters QUEUED. Repeating completion cannot create a second pipeline or reset a ready asset.

### 2. How does a sleeping worker hear about a task?

[The dispatcher](../internal/outbox/dispatcher.go) publishes `behemux.events.task.available`. Each API replica has an ephemeral JetStream subscription. A gateway registers a local waiter before the database lookup so it can catch a signal during the lookup. The [notification listener](../internal/scheduler/notifications.go) wakes one waiter in the matching organization or personal account on each replica. Assembly hints wake a separate control-plane loop.

[Claim](../internal/scheduler/handler.go) checks PostgreSQL immediately, waits up to 20 seconds when empty, and checks again on a signal. On timeout the agent makes a new request. If NATS is unavailable or the hint wakes an unsuitable worker, the next database check can still find queued work. No agent needs broker credentials.

[ClaimTask](../internal/scheduler/repo.go) locks the worker and organization rows while computing live quotas. It uses `FOR UPDATE SKIP LOCKED` on candidate tasks. Two API replicas can hear the same hint, but only one transaction can reserve the task. An expired lease consumes no quota.

### 3. Why can a second VM take over?

The [agent](../cmd/agent/main.go) receives a 60-second lease and renews it every 15 seconds during probing, encoding, upload and completion. A failed renewal cancels its local operation. The attempt number increments on every claim.

| Event | Database decision |
|---|---|
| A claims the 360p task | Attempt 1 owns a live lease |
| A disappears and its lease expires | Another claim can take over, even at a tenant limit of one |
| B claims the same task | Attempt 2 owns the lease |
| A returns and reports success | The old update gets HTTP 409 |
| A uses a still-valid signed PUT | It writes under 360p/attempt-1 only |
| B succeeds | The master references 360p/attempt-2/index.m3u8 |

This is why both checks matter. A database fence prevents stale status changes. A unique object prefix prevents stale bytes from replacing the winner's playlist or segments. The same rule works when the replacement reuses the original worker ID.

The API sweeps expired leases every five seconds. Retriable failures and abandoned attempts can run up to four times per task. A required task that runs out of attempts fails the job and cancels unfinished siblings. A failed poster is optional. Reclaim does a fresh encode of that rendition. Other successful renditions stay intact.

### 4. How does the API decide the video is complete?

[CompleteTask](../internal/scheduler/pipeline.go) validates ffprobe JSON against the declared container, duration, dimensions and codec. The rotated display height selects the ladder. Child tasks and the probe transition commit together.

Before accepting a completed rendition, [verifyOutput](../internal/scheduler/output.go) reads the variant playlist and checks its referenced objects. The database then rechecks the lease. Each completion locks the same parent job before counting remaining children. If the last two workers finish together, the second sees the first commit and queues a single ASSEMBLE task.

[AssembleNext](../internal/scheduler/assembly.go) claims that task inside the API, builds the master from successful attempts and uploads it outside the database transaction. A final transaction records the winning object keys, marks the asset READY, finishes the job and emits the completion event. A crashed assembler leaves a recoverable lease. Status progress is a fraction of completed steps, not an estimate of remaining wall time.

### 5. How does playback work?

[The playback handlers](../internal/media/playback.go) check owner or organization and playback scope. They rewrite private master references into authenticated API routes. Each variant resolves segments under its selected attempt and returns signed URLs valid for ten minutes. A long session may need to refresh the variant. Originals and segment bytes move directly between clients, agents and storage.

## Reproduce the failure tests

Use a disposable PostgreSQL database with migrations applied, plus nats-server, ffprobe and ffmpeg on PATH. The tests start loopback brokers and create private database schemas. They use an HTTP storage fixture with the MinIO signing client and injected user identity. Worker token authentication, database statements, JetStream delivery and FFmpeg processes run for real.

```sh
go test -tags=integration -count=1 -v ./cmd/agent
```

Read the [integration test](../cmd/agent/pipeline_integration_test.go) in order. TestAgentPipelineRecovery waits for an empty long poll, uploads the sample, simulates a crash by expiring the database lease, submits a stale write, and decodes five frames from the served master. TestAttemptFencingAndRetryBudget covers a reused worker identity, account isolation, exhausted attempts and invalid media without a broker. TestConcurrentFinalCompletions releases two goroutines together and checks for exactly one assembly decision.

For troubleshooting, inspect the task rows for a specific asset with a parameterized query.

```sql
SELECT task_type, rung_name, status, attempt, max_attempts,
       worker_id, lease_expires_at, progress, error
FROM transcode_tasks
WHERE asset_id = $1
ORDER BY created_at, rung_name;
```

If all rows remain queued, check that uploader and worker identities match, that the agent reports enough capacity and that the public storage endpoint is reachable. Retain winning objects while videos are live. Cleanup of abandoned attempt prefixes is a separate operational task.
