# JetStream delivery, from upload to recovery

For the default agent path see [task notifications and recovery](AGENT_PIPELINE.md). This walkthrough covers the shared outbox and the optional direct-mode durable upload consumer.

Start with one question. If a process stops at this line, who remembers the work?

```mermaid
sequenceDiagram
    participant API
    participant DB as PostgreSQL
    participant D as Dispatcher
    participant JS as JetStream
    participant C as Upload consumer
    API->>DB: Commit asset, job and outbox together
    D->>DB: Reserve pending events for 60 seconds
    D->>JS: Publish with stable event UUID
    JS-->>D: Publication confirmed
    D->>DB: Mark published using claim token
    JS->>C: Deliver media.uploaded
    C->>DB: Insert job or return existing job
    alt Database succeeds
        C->>JS: ACK
    else Transient failure
        C->>JS: Delayed NAK
    else Invalid or repeatedly failing
        C->>DB: Save original bytes and reason
        C->>JS: TERM only after successful save
    end
```

## Read the code in this order

1. [UploadStore.MarkUploaded](../internal/media/upload.go) commits the asset change and its event together. If the API stops after commit, PostgreSQL retains the event. The job is created in the same transaction. These paths converge on one unique database key.
2. [PGStore.Claim](../internal/outbox/dispatcher.go) selects eligible rows using `FOR UPDATE SKIP LOCKED`. A row lock ends with the SQL transaction. The same statement writes a token and expiry so a second dispatcher can see the reservation during the network call. The dispatcher can now release the database connection while waiting for NATS.
3. [Dispatcher.publish](../internal/outbox/dispatcher.go) uses the same event UUID on every attempt. A failed publication leaves the event pending. After 60 seconds a dispatcher can reserve it again. Only the current token can mark it published. The dispatcher drains full batches immediately and waits for `OUTBOX_POLL_INTERVAL` (default 2s) after an incomplete batch or an error. See the [timing experiment](OBSERVABILITY.md).
4. [RunUploads and handleUpload](../internal/media/consumer.go) pull one message at a time per subscriber. A 10-second database timeout fits inside the 30-second acknowledgment window. `Ack()` means the job exists. FFmpeg completion is tracked separately in PostgreSQL.
5. [JobRepo.Enqueue](../internal/media/repo.go) handles repeats with `ON CONFLICT (asset_id, pipeline_version)`. Imagine JetStream accepts event E, then the dispatcher dies before it marks E published. A retry within two minutes uses the same MsgID and can be deduplicated by JetStream. A later replay can reach PostgreSQL again. The unique key still produces a single job. This is at-least-once delivery with idempotent job creation. Encoding attempts can repeat.
6. [events.Run](../internal/platform/events/events.go) recreates the connection and its role after setup failure or disconnect. Delays grow from one second to 30 seconds. A missing stream at transcoder startup is recoverable. The direct worker pool keeps processing existing database jobs.

### How failures are handled

| Failure | Recovery |
|---|---|
| PostgreSQL temporarily rejects a job | Deliveries 1 through 9 schedule retries after 1, 2, 4, 8, 16, 32, 60, 60 and 60 seconds |
| Delivery 10 or later still fails | Save the original envelope and reason to `event_quarantine` before calling `Term()` |
| Malformed event | Attempt quarantine immediately |
| Quarantine write fails | Request redelivery. The broker has no finite delivery cap so this path can retry while the event is retained |
| Stream reaches its byte limit | Reject new publishes. The outbox retains the pending events until capacity returns |
| Stream reaches its age limit | Events expire even if unread. Alert on consumer lag well before this point |
| Agent or FFmpeg process stops | PostgreSQL job and task leases govern recovery. Agents still poll the gateway independently of JetStream |

## Upgrade and configuration

1. Inspect the current NATS store directory and back up stream and consumer state **before** recreating an existing container. The previous Compose command did not select the mounted directory. Restore existing data into the intended store if needed. A fresh volume alone cannot recover events already marked published.
2. Apply `make migrate` through [0012](../migrations/0012_pipeline_metrics.up.sql). Stop old dispatchers before launching new ones because old versions ignore claim tokens. Preserve quarantine records before rolling the migration back.
3. Configure the dispatcher and transcoder with the same NATS servers and stream. Start the dispatcher, then the transcoder for direct mode. Check logs for dispatcher startup and `upload consumer ready`.

| Variable | Default | Meaning |
|---|---|---|
| NATS_URL | nats://localhost:4222 | Comma-separated connection seeds |
| NATS_STREAM | BEHEMUX_EVENTS | Stream for behemux.events.> |
| NATS_REPLICAS | 1 | Set to 3 for a three-server cluster |
| NATS_MAX_BYTES | 10737418240 | 10 GiB per replica. Budget additional space for overhead |
| NATS_MAX_AGE | 168h | Seven days of replay history |

The dispatcher refuses to lower replication or apply limits that would immediately evict existing data. If startup reports this condition, preserve the current replication level and increase limits to fit retained history. Monitor stream bytes, oldest pending outbox age, consumer acknowledgment backlog, retry logs and quarantine count.

### Inspect failures

```sql
SELECT count(*) AS pending, now() - min(created_at) AS oldest
FROM outbox WHERE published_at IS NULL;

SELECT stream, sequence, subject, reason, recorded_at
FROM event_quarantine ORDER BY recorded_at DESC LIMIT 50;
```

For a valid quarantined upload, verify the original asset and pipeline version, correct the underlying failure and republish the original envelope to its subject with a fresh transport MsgID. Confirm a job exists before closing the incident. Keep invalid bytes quarantined for diagnosis. There is no automatic replay service. Restrict access to raw payloads.

## Test it locally

Use a disposable migrated PostgreSQL database in the public schema. Export `POSTGRES_DSN` to the test process. Install FFmpeg and ffprobe to also run the agent pipeline test. The integration suite starts real loopback-only brokers in temporary directories and terminates them during the tests. It does not use your configured NATS server.

```sh
go install github.com/nats-io/nats-server/v2@v2.10.29
# Put the Go binary directory on PATH.
go test -tags=integration -count=1 -v ./internal/outbox ./internal/platform/events ./internal/media
```

- [Outbox integration tests](../internal/outbox/dispatcher_integration_test.go) exercise simultaneous claims, expiry, stale tokens, a full stream, startup before provisioning, a rejected database insert, replay and malformed input.
- [Broker integration tests](../internal/platform/events/events_integration_test.go) kill a file-backed server, restart it with the same storage and verify unread work survives. They also kill a three-node stream leader, publish again and read the original event.
- [Consumer unit tests](../internal/media/consumer_test.go) cover retry exhaustion and quarantine failure without waiting through the full backoff schedule.

### Optional three-broker lab

Run `docker compose -f deploy/nats-cluster.yml up -d`. Use the following settings in the lab's application processes.

```dotenv
NATS_URL=nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224
NATS_REPLICAS=3
```

Use a separate test database and avoid running two dispatcher fleets against the same outbox with different brokers. The lab runs on one host and exposes unauthenticated clients on loopback. Production needs separate failure domains, authenticated clients, protected routes, TLS and independent storage. Never point production traffic at this lab.
