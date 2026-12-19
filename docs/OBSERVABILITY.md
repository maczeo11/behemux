# Measuring the distributed pipeline

Start with the [interactive benchmark report](benchmarks/pipeline.html) or inspect the [individual measurements](benchmarks/samples.json). The results are local observations. The metrics endpoint reads the deployment you actually run.

## Enable a scrape

1. Apply `make migrate` through [0012](../migrations/0012_pipeline_metrics.up.sql). Measurement begins with new claims. The migration does not reconstruct old attempts.
2. Give the API a dedicated, random `METRICS_TOKEN` of at least 32 bytes via your secret manager or local environment. Restart the API. Without a token the route is absent. A wrong token receives HTTP 401. Keep the endpoint on a private network and use TLS for remote scraping.
3. For a local check, run the following in PowerShell with the same token in the shell environment.

```powershell
$headers = @{Authorization = "Bearer $env:METRICS_TOKEN"}
(Invoke-WebRequest -Uri http://127.0.0.1:8080/metrics -Headers $headers).Content
```

The [Prometheus example](../deploy/prometheus.yml) reads the token from a file. Set the target to the address reachable from Prometheus. Scrape one logical API address per database. Every replica reports the same fleet. Summing replicas counts the fleet multiple times.

## From a lease to a measurement

[The scheduler](../internal/scheduler/repo.go) increments a task's attempt number on every claim. The task row alone only remembers its current owner. [The migration](../migrations/0012_pipeline_metrics.up.sql) stores one row per agent attempt in `task_attempts`, in the same transaction as the state change. Heartbeats update the lease deadline without creating extra history. A transaction rollback removes the measurement too.

Consider an agent that claims a rendition and disappears. The next claim can happen in two ways. Another worker can claim the expired RUNNING row directly. Alternatively, the maintenance sweep returns it to QUEUED, and an agent claims it later. The trigger recognizes both transitions, closes the old attempt at its deadline, and records that deadline as `previous_expiry` on the replacement. An ordinary retry after an explicit failure has no previous expiry.

```sql
SELECT attempt, outcome,
       claimed_at - queued_at AS wait,
       ended_at - claimed_at AS held,
       claimed_at - previous_expiry AS post_expiry
FROM task_attempts
WHERE task_id = $1
ORDER BY attempt;
```

The database supplies the timestamps, avoiding clock differences between VMs. An expired lease can outlive the actual process. The real instant of a remote crash is generally unknown. Measure the expiry-to-reclaim interval in production. In a controlled experiment, also measure from the deliberately abandoned claim.

The [snapshot query](../internal/observability/snapshot.sql) reads fleet totals in one PostgreSQL statement. [The HTTP handler](../internal/observability/metrics.go) checks the bearer token, limits the query to three seconds, and exports Prometheus text. It returns 503 when the query fails. Metric names come from a fixed list. Asset IDs, tenant IDs, signed URLs and worker IDs never appear as labels.

## Read the dashboard

All series are gauges with the prefix `behemux_pipeline_`. Rolling counts can decrease as old observations leave the five-minute window. Use their values directly. Applying Prometheus `rate()` to them would measure the change in an already windowed statistic.

| Question | PromQL | Interpretation |
|---|---|---|
| How many videos finish per minute? | `60 * behemux_pipeline_videos_per_second` | Successful agent jobs over the last 300 seconds, normalized to one minute. Includes idle time |
| How long do new tasks wait? | `behemux_pipeline_queue_p95_seconds` | 95th percentile from creation to first claim among tasks claimed in five minutes. Compare with `first_claims_5m` |
| Are any tasks still waiting? | `behemux_pipeline_oldest_queued_seconds` | Current age since the latest queue transition. Also check `queued_tasks`. Unclaimed tasks have no completed wait sample yet |
| How busy are workers? | `100 * behemux_pipeline_worker_utilization_ratio` | Unexpired agent leases on online workers divided by their summed concurrency slots. Workers must have reported within 45 seconds |
| How quickly does another worker take over? | `behemux_pipeline_recovery_p95_seconds` | 95th percentile from the old deadline to the replacement claim. Check `recoveries_5m` for sample size and `expired_leases` for outstanding work |
| Is notification delivery falling behind? | `behemux_pipeline_oldest_notification_seconds` | Age of the oldest task notification awaiting broker confirmation. This measures the outbox side of delivery |
| How long until playback? | `behemux_pipeline_ready_p95_seconds` | Job creation to successful completion including master assembly. Check `jobs_failed_5m` separately |

A latency percentile with no observations is `NaN`. Zero workers also yields an undefined utilization ratio. A zero queue count is a real zero. Snapshot utilization is an instantaneous measure of assigned capacity, including I/O and probe work. CPU and GPU use require separate host telemetry.

**Diagnosis example.** High wait and high occupancy suggest checking capacity and quotas. High wait and low occupancy suggest inspecting the notification backlog, worker eligibility, owner matching and dispatcher interval first. If completed wait appears low but the oldest queued task is growing, some work may never be claimed.

### Data lifecycle

Attempt history follows the parent task via a cascading foreign key. Without job cleanup, history grows by one row per claim. Establish retention for terminal jobs according to replay and audit requirements. Keep attempts for unfinished tasks so subsequent reclaims retain their history. Back up historical measurements before rolling migration 0012 back.

## Reproduce the measurements

Use a disposable PostgreSQL database with schema creation privileges. Export `POSTGRES_DSN` in the test process. Put `nats-server`, `ffmpeg` and `ffprobe` on PATH. The existing [agent walkthrough](AGENT_PIPELINE.md) describes the fixture. Benchmarks create private schemas, start separate JetStream servers, and clean up at the end. They do not use the configured production NATS stream.

```sh
make bench-pipeline
make bench-dispatch
make bench-recovery
```

Without Make, use the following commands. The recovery benchmark takes at least a minute per repetition.

```sh
go test -tags=integration -run='^$' -bench='^BenchmarkPipeline$' -benchtime=1x -count=6 -timeout=10m -v ./cmd/agent
go test -tags=integration -run='^$' -bench='^BenchmarkFastDispatch$' -benchtime=1x -count=6 -timeout=10m -v ./cmd/agent
go test -tags=integration -run='^$' -bench='^BenchmarkRecovery$' -benchtime=1x -count=1 -timeout=4m -v ./cmd/agent
```

[The benchmark harness](../cmd/agent/benchmark_integration_test.go) uses one isolated burst per Go benchmark iteration. Keep `-benchtime=1x` and increase `-count` for more independent bursts. The verbose output includes a JSON line marked `PIPELINE_SAMPLE` for each run. The report is a saved snapshot of the local measurements.

1. The harness uploads four copies of a six-second 640×360 fixture before starting the measured window. Workers are already registered and waiting for a notification. The organization concurrency cap equals the number of agents.
2. The API accepts four upload completions. Each video produces a probe, two HLS encodes and a poster. The master assembly runs in the API. The benchmark requires four READY videos and 16 successful agent tasks, with zero retries for the clean runs.
3. The measurement window runs from the first database job creation to the last completed job. This excludes source upload, server startup and the test client's final polling delay. Use the custom metrics for comparison. Go's default ns/op also includes client-side overhead.
4. The SQL in the benchmark calculates each first claim wait and successful lease duration. The benchmark uses exact occupancy over the burst, whereas the live gauge is a snapshot. Both exclude API assembly from occupied worker slots. Assembly still contributes to elapsed time.
5. In recovery mode a worker claims a rendition and stops reporting. A replacement connects with the same one-slot organization limit. The test lets the 60-second lease expire naturally. It checks for exactly one extra attempt and requires the video to reach READY.

```go
videosPerMinute := 60 * float64(clips) / elapsedSeconds
utilizationPct := 100 * busySeconds / (elapsedSeconds * float64(workers))
```

If two workers finish four videos in five seconds and hold leases for 4.8 seconds combined, throughput is 48 videos/minute and utilization is 48%. A faster encoder, shorter notification waits and shorter finalization delays can all change these numbers.

## Local benchmark results

Windows amd64, AMD Ryzen 7 7445HS, PostgreSQL 18, NATS Server 2.10.29 and FFmpeg 9.1. Agent clients ran in one Go test process and launched real FFmpeg subprocesses on the same host. The MinIO signing SDK used an in-memory HTTP storage fixture over loopback. These measurements exclude real S3 network latency, cross-VM traffic and long-source encoding.

Each row summarizes six bursts, with four videos per burst. Each column is a median across runs. The queue p95 column is the median of six per-burst p95 values, each from 16 initial claims. A short burst rate is an extrapolation, not sustained production capacity.

| Agents | Outbox poll | Videos/min | Queue p50 | Queue p95 | Busy slots | Batch duration |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2 s | 29.87 | 0.59 s | 4.43 s | 52.5% | 8.03 s |
| 2 | 2 s | 48.24 | 0.39 s | 3.29 s | 48.2% | 4.97 s |
| 4 | 2 s | 48.31 | 0.52 s | 2.41 s | 27.5% | 4.97 s |
| 2 | 250 ms | 75.49 | 0.35 s | 1.63 s | 80.6% | 3.18 s |

Going from two agents to four reduced the tail of the initial queue wait while leaving median burst throughput nearly unchanged. At two agents, reducing the dispatcher sleep improved median throughput by 56% and reduced p95 wait by 50%. The dispatcher checks for committed rows more frequently, which can wake agents and the assembler earlier. Its idle polling frequency also rises from 0.5 to 4 queries per second per dispatcher. The API's periodic maintenance pass can also pick up assembly work.

The default remains two seconds. To try the shorter setting, set `OUTBOX_POLL_INTERVAL=250ms` on the dispatcher and restart it. Compare PostgreSQL load, oldest pending notification age and end-to-end latency under representative traffic before adopting it. The benchmark scenarios pin their own intervals for reproducibility.

### Recovery under a one-slot limit

The benchmark treats the abandoned rendition claim as the moment of failure. It stops renewing that claim and lets the actual 60-second lease expire. A standby agent then finishes the work. This simulates a silent worker without killing a VM.

| Trial | Claim to reassignment (s) | Expiry to reassignment (s) | Claim to READY (s) |
|---:|---:|---:|---:|
| 1 | 61.827 | 1.829 | 63.841 |
| 2 | 61.717 | 1.718 | 63.739 |
| 3 | 61.946 | 1.948 | 63.873 |

Median reassignment took 61.83 seconds, including 1.83 seconds after expiry. Median time to READY was 63.84 seconds. A faster notification alone cannot release an unexpired lease. Shortening the lease would also increase the risk that a delayed heartbeat causes duplicate work.
