CREATE TABLE workers (
    id                UUID PRIMARY KEY,
    org_id            UUID REFERENCES orgs(id) ON DELETE CASCADE,
    name              TEXT NOT NULL CHECK (length(trim(name)) BETWEEN 1 AND 80),
    arch              TEXT NOT NULL CHECK (arch IN ('arm64','amd64')),
    cpu_cores         INTEGER NOT NULL CHECK (cpu_cores > 0),
    ram_mb            INTEGER NOT NULL CHECK (ram_mb > 0),
    free_ram_mb       INTEGER NOT NULL CHECK (free_ram_mb >= 0),
    free_disk_mb      BIGINT NOT NULL CHECK (free_disk_mb >= 0),
    encoders          JSONB NOT NULL DEFAULT '[]'::jsonb,
    max_concurrency   INTEGER NOT NULL CHECK (max_concurrency > 0),
    active_tasks      INTEGER NOT NULL DEFAULT 0 CHECK (active_tasks >= 0),
    cost_tier         TEXT NOT NULL DEFAULT 'local' CHECK (cost_tier IN ('local','spot','serverless')),
    status            TEXT NOT NULL DEFAULT 'ONLINE' CHECK (status IN ('ONLINE','DRAINING','OFFLINE')),
    token_hash        TEXT NOT NULL UNIQUE,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_workers_eligible ON workers (status, cost_tier, last_heartbeat_at)
    WHERE status = 'ONLINE';

CREATE TRIGGER trg_workers_updated
    BEFORE UPDATE ON workers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

CREATE TABLE transcode_tasks (
    id               UUID PRIMARY KEY,
    job_id           UUID NOT NULL REFERENCES transcode_jobs(id) ON DELETE CASCADE,
    asset_id         UUID NOT NULL REFERENCES media_assets(id) ON DELETE CASCADE,
    org_id           UUID REFERENCES orgs(id),
    task_type        TEXT NOT NULL CHECK (task_type IN ('PROBE','ENCODE_RUNG','POSTER','ASSEMBLE')),
    rung_name        TEXT NOT NULL DEFAULT '',
    required_ram_mb  INTEGER NOT NULL DEFAULT 256 CHECK (required_ram_mb > 0),
    preferred_arch   TEXT CHECK (preferred_arch IN ('arm64','amd64')),
    estimated_cost   DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (estimated_cost >= 0),
    status           TEXT NOT NULL DEFAULT 'QUEUED' CHECK (status IN ('QUEUED','RUNNING','SUCCEEDED','FAILED','CANCELLED')),
    worker_id        UUID REFERENCES workers(id),
    lease_expires_at TIMESTAMPTZ,
    attempt          INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    progress         DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (progress >= 0 AND progress <= 1),
    speed            DOUBLE PRECISION,
    result           JSONB,
    error            TEXT,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_task_job_type_rung UNIQUE (job_id, task_type, rung_name)
);

CREATE INDEX idx_tasks_claimable ON transcode_tasks (status, lease_expires_at, created_at)
    WHERE status IN ('QUEUED','RUNNING');
CREATE INDEX idx_tasks_job ON transcode_tasks (job_id, status);

CREATE TRIGGER trg_transcode_tasks_updated
    BEFORE UPDATE ON transcode_tasks
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
