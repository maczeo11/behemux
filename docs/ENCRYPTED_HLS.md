# From MP4 to encrypted HLS

A copied segment needs its content key to play. The player fetches media from private storage and obtains keys from Behemux. Authorized viewers can retain both. Use DRM if your licensing requirements call for a protected decoder.

```mermaid
flowchart LR
    Source[MP4] --> Agent[FFmpeg agent]
    Agent -->|Encrypted segments| Storage[(Private storage)]
    Agent -->|Variant playlist| Storage
    API[Behemux API] -->|Attempt secret| Agent
    Player -->|Identity and session| API
    API -->|Playlist and authorized key| Player
    Storage -->|Signed segment requests| Player
```

## Configure once

| Component | Production configuration |
| --- | --- |
| API | Set `HTTP_HOST=127.0.0.1` behind [Caddy](../deploy/Caddyfile). Disable demo login and replace development credentials. |
| API and direct transcoder | Share a dedicated `HLS_MASTER_KEY`. Configure HTTPS for both `S3_ENDPOINT` and `S3_PUBLIC_ENDPOINT`. |
| Remote agent | Set `BEHEMUX_API_URL` to the HTTPS API and provide a worker credential. |
| All processes | Set `APP_ENV=production` explicitly. |

Generate 32 random bytes with `openssl rand -hex 32`. Store the 64 hex characters securely as HLS_MASTER_KEY. Every API replica and trusted direct transcoder must use the same value. Never give it to agents. A private untracked .env works locally. Empty keeps legacy clear development mode.

**Upgrade carefully.** Drain old jobs and upgrade encoders together. Protected mode refuses legacy clear variants. Re-encode old videos from their originals before switching viewers. Back up the master separately. Losing or replacing it makes existing encrypted media unreadable. There is no automatic key rotation.

The proxy must overwrite `X-Forwarded-Proto`. Keep untrusted processes off the proxy host and route health checks and metrics through the proxy.

## Trace one worker

1. Upload completion schedules a probe. JetStream wakes agents. PostgreSQL grants the lease. [The scheduler](../internal/scheduler/pipeline.go) uses the probe and [ladder](../internal/media/transcode/ladder.go) to schedule one full-timeline encode per resolution.
2. [Claim](../internal/scheduler/handler.go) returns a signed source URL and an encode secret limited to one asset, version, resolution and attempt. Never log claim bodies. A retry gets a different output directory and secret.
3. [processTask](../cmd/agent/main.go) selects the rung, copies the runner and calls [RunRendition](../internal/media/transcode/runner.go). FFmpeg reads the source URL, potentially using range requests. Go does not buffer the whole video. Each rung can read the same MP4 again.
4. [RenditionArgs](../internal/media/transcode/args.go) sets H.264, AAC and MPEG-TS packaging. At 24 frames per second, a 48-frame group of pictures spans two seconds. Three groups give a six-second target. The last segment may be shorter.
5. [Key setup](../internal/media/transcode/encryption.go) derives a 16-byte key using the rendition secret and a fresh public ID. FFmpeg reads a key info file containing a relative URI and private file path. It encrypts segments using AES-128 CBC with sequence-based IVs. Temporary key files live outside the upload directory and are removed on return. Use private temporary storage and clean up abandoned files after crashes.
6. The agent uploads segments and a variant playlist. [Completion](../internal/scheduler/output.go) verifies playlist structure, the key directive and object presence. [Assembly](../internal/scheduler/assembly.go) selects winning attempts and publishes a text master playlist. No further video encode occurs. The [direct worker](../internal/media/transcode/worker.go) uses the same runner and its own assembly logic.

A 14-second 720p source could produce this tree.

```text
master.m3u8
  720p/attempt-1/index.m3u8
    seg_00000.ts   0–6 s
    seg_00001.ts   6–12 s
    seg_00002.ts  12–14 s
  480p/attempt-2/index.m3u8
  360p/attempt-1/index.m3u8
  240p/attempt-1/index.m3u8
```

## Play a video

All paths below are relative to /api/v1/videos/{id}/. Use normal playback authentication on every API request. Keep organization keys on the backend. Never forward credentials to object storage.

- POST `playback-sessions` with a bearer credential to start or renew. The response contains expires_in and master_url. GET `master.m3u8` also starts a session. Preserve the HttpOnly, SameSite=Strict cookie. It is Secure in production, scoped to the video path and expires after 15 minutes.
- GET `variants/{rung}/index.m3u8` with the cookie and normal authentication. The playlist contains signed storage URLs and a relative EXT-X-KEY URI.
- GET `variants/{rung}/keys/{key}.bin` checks the same session, caller, organization, permissions, asset version and winning manifest. It returns 16 binary bytes with private, no-store caching.
- Renew the session and reload the variant before ten-minute storage URLs expire, including after long pauses. The server cannot refresh a playlist already held by a VOD player.

Session signatures use a separate HMAC context from media secrets. There is no per-session revocation list. Revoking an API key blocks new authenticated requests but cannot recall keys or signatures already delivered. An authorized viewer can retain keys and media. AES HLS is not DRM. Trust workers with originals and rendition secrets. Secure originals, posters, playlists and infrastructure separately.

## Troubleshooting

| Symptom | Check first |
| --- | --- |
| Master loads but the variant returns 401 | Keep the cookie from the master response. Send it with the original playback credential on the same site. |
| Key endpoint returns 404 | Reload the variant. Use its relative key URI and confirm the asset belongs to the caller. |
| Storage returns 403 after a pause | Reload the variant for fresh signatures. Renew an expired session first. |
| Playback breaks after a rollout | Confirm the original master secret is available on every API replica and that the asset was encoded with protection enabled. |

## Verify

```sh
go test ./internal/media -run TestEncryptedPlayback -count=1 -v
go test -tags=integration ./cmd/agent -run TestEncryptedAgentRecovery -count=1
```

Install FFmpeg. The second test also needs PostgreSQL and nats-server. It uses a local storage fixture unless TEST_MINIO_ENDPOINT is set. See [the pipeline guide](AGENT_PIPELINE.md), [FFmpeg HLS](https://ffmpeg.org/ffmpeg-formats.html#hls-2) and [RFC 8216](https://www.rfc-editor.org/rfc/rfc8216.html#section-5).
