# Behemux · CMAF migration plan

**Proposal for review** · Baseline [fa30bf9](https://github.com/maczeo11/behemux/tree/fa30bf9) · No production changes

## Decision

Keep the existing encrypted MPEG-TS path as the default. Introduce CMAF as a second packaging profile delivered through HLS. Keep the upload API, PostgreSQL leases, outbox, JetStream wakeups and published master URL. Defer DASH, low-latency delivery and DRM licensing to separate decisions.

**First deliverable** — Prove that the exact production image can package, decrypt and play an 18-second fixture across three segments. Test separate H.264 video and AAC audio tracks, aligned timestamps and a resolution change. A successful FFmpeg exit alone is insufficient.

## 1 · Prove the format and encryption path

| Today | Proposed CMAF profile |
| --- | --- |
| Multiplexed MPEG-TS files | Initialization object and fragmented MP4 media per track |
| Each resolution encodes its own AAC | One common audio track per selected language or audio profile |
| Whole-segment AES-128 CBC | Evaluate HLS SAMPLE-AES with CBCS for the target players |
| AES ciphertext size check | Inspect track times, fragment structure, key IDs and sample encryption metadata |
| Private signed segment references | Private signed initialization and fragment references |

Inspect the HLS muxer and encryption capabilities in the pinned runtime image. The Dockerfile installs the distribution's FFmpeg build. Compare a supported FFmpeg build with an external packager if the installed version lacks required capabilities. Test with Safari and the intended browser player before committing to key delivery. Do not equate fMP4 support with CMAF compliance or CBCS with DRM. Never silently downgrade protected jobs to clear media.

## 2 · Version the packaging contract

- Add a persisted packaging profile to the job and the published asset. Backfill existing rows as MPEG-TS. Reserve pipeline_version for immutable output generations. The current schema already enforces a unique job per asset and pipeline version.
- Advertise worker capabilities at registration. Schedule new jobs only on compatible workers. Support mixed fleets during rollout. Keep input probing independent of the output format.
- Give each attempt its own private output prefix. Example layout follows.

```text
renditions/{asset}/v2/
  video/720p/attempt-1/{init.mp4,seg_00000.m4s,index.m3u8}
  video/360p/attempt-2/{init.mp4,seg_00000.m4s,index.m3u8}
  audio/en/attempt-1/{init.mp4,seg_00000.m4s,index.m3u8}
  master.m3u8
```

## 3 · Update both encoding paths

| Source | Change and acceptance criterion |
| --- | --- |
| internal/media/transcode/args.go and runner.go | Select the packager per profile. Keep the current two-second GOP and six-second target to isolate packaging changes. |
| internal/media/transcode/worker.go and cmd/agent/main.go | Use the same output contract in direct and agent modes. Verify content types and keep keys outside uploaded output. |
| internal/scheduler/handler.go and output.go | Allow only expected init and media filenames. Check an init object per track, ordered fragments, valid timestamps and the winning attempt. Preserve legacy checks for TS. |
| internal/scheduler/assembly.go | Wait for required audio and video outputs, build audio groups and publish only verified track references. Test audio-free sources. |
| internal/media/transcode/master.go and internal/media/protection.go | Parse allowed EXT-X-MAP, EXT-X-MEDIA and EXT-X-KEY forms explicitly. Sign private init and media URLs and reject foreign or cross-attempt references. Bind key authorization to the selected generation and track. |

## 4 · Prove recovery and playback

- Run the existing TS recovery suite alongside CMAF under the race detector. Kill an agent between init and fragment upload. Confirm the next attempt wins and the stale one cannot publish or supply keys.
- Validate output with a CMAF conformance tool and real players. Cover seek, adaptive switches, silent input, short final fragments, audio sync, expired sessions, storage URL renewal and cross-organization rejection.
- Test a long video through both the 10-minute signed URL and 15-minute session boundaries. Implement and verify refresh before rollout.
- Compare both formats on identical inputs and machines. Record time to first frame, p95 seek delay, rebuffering, bytes stored, CPU time, queue wait and recovery latency. Agree on thresholds before the canary.

## 5 · Release and rollback

1. Ship compatible readers first. Write both generations for test assets and compare playback without changing viewer traffic.
2. Opt in one internal organization. Preserve a prior published generation and keep active sessions pinned to it until they end.
3. Atomically switch the published version, master key path, rendition metadata and packaging profile after validation. Retain old objects and key material for rollback.
4. On any authorization regression, clear media exposure or playback failure, stop new CMAF jobs and restore the previous generation. Do not fall back to unencrypted output.
5. Backfill from originals in bounded batches after measuring cost. Delete prior generations only after the rollback window and sessions have expired.

Further reading includes [FFmpeg HLS muxer](https://ffmpeg.org/ffmpeg-formats.html#hls-2), [HLS fragmented MP4](https://www.rfc-editor.org/rfc/rfc8216.html#section-3.3), [HLS encryption methods](https://www.rfc-editor.org/rfc/rfc8216.html#section-4.3.2.4), [Apple CMAF overview](https://developer.apple.com/documentation/http-live-streaming/about-the-common-media-application-format-with-http-live-streaming-hls).
