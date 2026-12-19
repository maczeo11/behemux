# Behemux database guide through 0012

Start with one upload. Alice belongs to Studio, uploads a video and requests processing. The video stays the same even if the encoding policy changes or a machine fails.

| Question | Row | What changes when something goes wrong? |
|---|---|---|
| Which video? | media_assets A | Keeps the source key and the current playback pointer |
| Which processing run? | transcode_jobs J for A, version 1 | A new pipeline version can create another job |
| Which piece of work? | transcode_tasks T for J, ENCODE_RUNG, 360p | A retry reuses T and increments its attempt |
| Who tried it? | task_attempts (T, 1), then (T, 2) | Each claim gets its own interval and outcome |

## All 17 foreign keys

Read left to right. `||` means the child must have one parent, `|o` means the parent is optional, and `o{` means a parent can have zero or many children. Each edge names the column in the child. Dashed lines indicate that the child has its own identity independent of the parent key. Solid lines indicate that the parent key participates in the child's primary key.

```mermaid
erDiagram
    users ||..o{ refresh_token_families : user_id
    users ||--o{ idempotency_keys : user_id
    users |o..o{ audit_log : actor_id
    users ||--o{ org_memberships : user_id
    orgs ||--o{ org_memberships : org_id
    orgs ||..o{ api_keys : org_id
    users |o..o{ api_keys : created_by
    users ||..o{ media_assets : owner_id
    orgs |o..o{ media_assets : org_id
    media_assets ||..o{ transcode_jobs : asset_id
    orgs |o..o{ workers : org_id
    users |o..o{ workers : owner_id
    transcode_jobs ||..o{ transcode_tasks : job_id
    media_assets ||..o{ transcode_tasks : asset_id
    orgs |o..o{ transcode_tasks : org_id
    workers |o..o{ transcode_tasks : worker_id
    transcode_tasks ||--o{ task_attempts : task_id
    outbox
    event_quarantine
    schema_migrations
```

There are **14 application tables** plus the migration runner's own ledger. A user may belong to many organizations and each organization may include many users. The membership row is where the role belongs because Alice can be an owner in Studio and a viewer elsewhere.

### Links outside the foreign key graph

| Column or pair | Meaning | Why it matters |
|---|---|---|
| outbox.aggregate_type + aggregate_id | Identifies the entity that emitted the event | One table can carry events for different entity types. A deleted entity can leave historical events. |
| audit_log.target_type + target_id | Identifies the object acted on | Text accommodates several ID formats. The target may disappear. |
| event_quarantine.stream + sequence | Identifies a broker record | A malformed payload can be kept even if it has no readable event ID. |
| transcode_jobs.worker_id | Text used by direct processing | Only the task's worker_id has a foreign key to workers. |
| task_attempts.worker_id | UUID captured at claim time | History can identify a former worker even if there is no matching worker row. |
| media_assets.storage_key, poster_key, master_key and users.avatar_key | Object storage paths | PostgreSQL cannot verify that a referenced object exists or decodes. |
| schema_migrations.version | Number matching an embedded file pair | No application row depends on a migration row. |

### What PostgreSQL guarantees

Deleting an asset cascades to its jobs and tasks, then to attempt history. Deleting a user cascades to sessions, idempotency records and memberships. Deleting an organization cascades to memberships, keys and its workers. Other references use the default NO ACTION and can block the entire delete. For example, an audit actor reference can prevent deleting a user. A nullable reference does not automatically become NULL. Changing a status to DELETED triggers no delete cascade.

A task references both a job and an asset for convenient lookups. Each reference must exist, but separate foreign keys allow a task to point at a different asset from its job. Likewise, org consistency and worker eligibility require application checks. A status CHECK limits allowed words. It cannot enforce the order of transitions by itself.

## Running and reversing migrations

[embed.go](../migrations/embed.go) bundles SQL into the executable. The [runner](../cmd/migrate/main.go) orders versions numerically and runs each migration and its ledger change in one transaction. If 0012 fails after 0011 commits, 0011 stays applied. The ledger records version, name and time without a checksum. Add a new numbered pair for future changes because editing an applied file will not rerun it.

- `go run ./cmd/migrate status` lists applied and pending versions.
- `make migrate` applies pending versions.
- `make migrate-down` reverses only the latest version. Dropping a table loses its rows. Applying the up file again recreates the structure with no recovery of that data.

## The twelve migration pairs

### 0001 extensions and helpers · [up](../migrations/0001_extensions_and_helpers.up.sql) · [down](../migrations/0001_extensions_and_helpers.down.sql)

**Shared helpers.** citext makes email comparisons case insensitive. pgcrypto supplies UUID support on installations that need it. A single BEFORE UPDATE function assigns NEW.updated_at so every attached table follows the same rule even for writes outside Go. now() uses transaction time. Down removes the helper after dependent triggers are gone and leaves shared extensions installed.

### 0002 users · [up](../migrations/0002_users.up.sql) · [down](../migrations/0002_users.down.sql)

**Users.** The caller supplies a UUID so references can be prepared before insertion. UNIQUE on a CITEXT email prevents Alice and alice registering the same address. Role describes global privileges. Status separates suspension or soft deletion from physical deletion. CHECK constraints limit role, status and display name length. The trigger tracks edits. Down drops the account table after dependent versions have been removed.

### 0003 refresh token families · [up](../migrations/0003_refresh_token_families.up.sql) · [down](../migrations/0003_refresh_token_families.down.sql)

**Sessions.** A family models one chain of refresh tokens. Rotating current_jti keeps a single current identifier per family. A unique index prevents sharing it between families. Comparing an old identifier with the current one lets the application detect reuse and revoke the family without logging out other devices. The partial index skips revoked families. Expiry still needs checking. Down discards session state.

### 0004 outbox · [up](../migrations/0004_outbox.up.sql) · [down](../migrations/0004_outbox.down.sql)

**Outbox.** Insert the business change and the intent to publish in one transaction. A rollback removes both. The identity key orders scans cheaply and the unique event UUID stays stable across publish retries. JSONB carries different payloads and event_version allows their shape to evolve. The partial index only includes unpublished rows. A crash after broker acknowledgement but before published_at can cause a duplicate, so consumers must tolerate repeats. The Kafka comment is historical. The dispatcher uses JetStream. Down discards pending and published events.

### 0005 idempotency keys · [up](../migrations/0005_idempotency_keys.up.sql) · [down](../migrations/0005_idempotency_keys.down.sql)

**Request retries.** PRIMARY KEY (user_id, endpoint, key) scopes a retry to one user and operation. A request hash lets the handler reject the same key with different input. IN_FLIGHT distinguishes concurrent work from a COMPLETED response that can be replayed. The expiry index helps cleanup queries. An index alone never deletes expired rows. Down loses the replay cache, so a retried operation may execute again.

### 0006 audit log · [up](../migrations/0006_audit_log.up.sql) · [down](../migrations/0006_audit_log.down.sql)

**Audit history.** Nullable actor_id accommodates actions without a user. actor_role preserves the role at the time. JSONB before and after can represent changes to different entities. Actor and target indexes put equality filters first and newest timestamps next for timeline queries. The schema alone does not enforce append-only access. Down removes the history.

### 0007 media · [up](../migrations/0007_media.up.sql) · [down](../migrations/0007_media.down.sql)

**Video and processing run.** A media asset describes a source, probe metadata and playback outputs. Common filters use typed columns while flexible encoder output fits JSONB. READY requires a master key and REJECTED requires a reason. The owner index supports recent uploads and the partial UPLOADED index helps find stalled work. A job holds progress, errors and leases for a processing version. UNIQUE (asset_id, pipeline_version) prevents duplicate runs for that version. The claim index skips finished jobs. The original tasks JSONB field is separate from the schedulable rows added in 0009. Down drops jobs before assets to respect the dependency.

### 0008 orgs and api keys · [up](../migrations/0008_orgs_and_api_keys.up.sql) · [down](../migrations/0008_orgs_and_api_keys.down.sql)

**Teams and credentials.** A unique slug gives an organization a readable identifier. A positive concurrency limit represents its budget. The membership primary key prevents two roles for one user in the same org. Keys belong to the organization even when their creator changes role. A hash supports verification and a prefix helps identify the key. The active-key index excludes revoked keys. Nullable media_assets.org_id keeps existing personal uploads valid. Down first detaches assets and then removes keys, memberships and organizations, losing the associations.

### 0009 workers and tasks · [up](../migrations/0009_workers_and_tasks.up.sql) · [down](../migrations/0009_workers_and_tasks.down.sql)

**Distributed work.** Workers advertise capacity, architecture, encoder support, heartbeat and cost tier. The online index narrows candidate searches. A task is an independently claimable unit with a lease, result and resource requirements. UNIQUE (job_id, task_type, rung_name) allows 240p and 360p in parallel but only one 360p task per job. The empty string default gives non-rung work a stable unique key because ordinary SQL uniqueness permits multiple NULLs. The claim index finds waiting or expired work and the job index helps check completion. Down drops tasks before workers.

### 0010 outbox claims · [up](../migrations/0010_outbox_claims.up.sql) · [down](../migrations/0010_outbox_claims.down.sql)

**Dispatcher recovery.** claim_until bounds ownership of an outbox row. claim_token distinguishes the current publisher from a stale process that wakes after reassignment. A token-checked update prevents the old process marking somebody else's claim published. It cannot retract a duplicate already sent. Quarantine stores raw BYTEA even when parsing fails. The stream and sequence primary key prevents recording one broker message twice. Down drops quarantine evidence and both claim columns. Stop dependent dispatchers before rollback.

### 0011 agent pipeline · [up](../migrations/0011_agent_pipeline.up.sql) · [down](../migrations/0011_agent_pipeline.down.sql)

**Agent orchestration.** execution_mode defaults to direct so existing jobs retain their original execution path. Worker owner_id supports personal scope. max_attempts defaults to four and prevents unlimited retries when enforced by the scheduler. Partial indexes support counting live leases per organization and worker. The AFTER trigger writes task.available into the outbox in the same transaction whenever a task is inserted queued or its status is written as QUEUED. It reads owner_id from the asset. Repeated QUEUED writes can create multiple notifications. The claim decides who runs. Down explicitly refuses to proceed while agent jobs are queued or running, then removes the trigger before the function and dependent columns.

### 0012 pipeline metrics · [up](../migrations/0012_pipeline_metrics.up.sql) · [down](../migrations/0012_pipeline_metrics.down.sql)

**Attempt history.** A mutable task row loses old claim times. PRIMARY KEY (task_id, attempt) keeps one interval per claim. The trigger detects a change of attempt even when the status stays RUNNING during direct reassignment. Heartbeat-only updates leave history alone. clock_timestamp() samples actual trigger time. An expired interval ends at lease expiry so later waiting time is excluded from busy time. previous_expiry enables recovery measurements. ASSEMBLE runs in the API and is excluded from worker utilization. Time indexes support recent claims, endings, agent completions and online heartbeats. Existing claims are not backfilled. Down removes instrumentation and its history while leaving tasks intact.

## Follow one retry in SQL

For a task created at 12:00:00 and claimed at 12:00:03, first queue wait is three seconds. If that lease expires at 12:01:03 and another agent claims at 12:01:05, recovery after expiry is two seconds. Grouping by job alone would hide which rendition stalled.

```sql
SELECT j.asset_id, j.pipeline_version, t.id AS task_id, t.task_type, t.rung_name,
       a.attempt, a.worker_id, a.outcome,
       a.claimed_at - a.queued_at AS wait_for_attempt,
       a.claimed_at - a.previous_expiry AS recovery_after_expiry
FROM transcode_jobs AS j
JOIN transcode_tasks AS t ON t.job_id = j.id
LEFT JOIN task_attempts AS a ON a.task_id = t.id
WHERE j.execution_mode = 'agent'
ORDER BY j.created_at DESC, t.created_at, t.id, a.attempt
LIMIT 50;
```

LEFT JOIN keeps queued tasks and API assembly visible. A NULL recovery interval means there is no recorded preceding expiry. See the [metrics query](../internal/observability/snapshot.sql) for fleet aggregates and the [pipeline guide](AGENT_PIPELINE.md) for playback.
