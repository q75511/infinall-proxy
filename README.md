# infinall-proxy

An OpenAI-compatible gateway in front of [infinall.ai](https://app.infinall.ai): chat completions,
video generation, and a self-hosted admin panel. Single Go binary, no runtime dependencies.

> This is an unofficial reverse-engineered client. It is not affiliated with infinall.ai.
> You are responsible for how you use it and for complying with the upstream service's terms.

## What it does

- **OpenAI-shaped API.** `POST /v1/chat/completions` and `POST /v1/videos` speak the OpenAI
  protocol, so the official SDKs work unmodified. `GET /v1/videos/{id}` polls, and
  `GET /v1/videos/{id}/content` streams the finished MP4.
- **Account pool.** Holds a set of upstream accounts, refreshes their access tokens from stored
  refresh tokens, and hands each request to one idle account. An account serves one request at a
  time; long-unused accounts are preferred so load spreads evenly.
- **Local video library.** Finished renders are downloaded to disk and served from the gateway, so
  playback and download never depend on an expiring upstream signed URL. A retention window
  deletes old files.
- **Admin panel.** Overview, account pool, API keys, video library, logs, call log, settings, and
  API docs — embedded in the binary, no build step.

## Quick start

```sh
docker compose up -d
```

Then open `http://localhost:8890` and enter the admin password you set in `ADMIN_PASSWORD`.

Without Docker:

```sh
ADMIN_PASSWORD=change-me go run .
```

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8890` | Listen port |
| `DATA_DIR` | `/data` | State, logs, and downloaded videos |
| `ADMIN_PASSWORD` | *(empty)* | Admin panel password. Set it — an empty value disables admin login |

## Adding an account

The pool stores upstream **refresh tokens**, not passwords. Each account's refresh token is
rotated by the upstream on every use, so the gateway keeps the latest one in `DATA_DIR/state.json`.

To get a refresh token: log in at `app.infinall.ai` in a browser, open DevTools →
Application → Cookies → `api.infinall.ai` → copy `refresh_token`. Paste it into the panel's
pool page.

> The token is single-use and rotates. Once the gateway refreshes with it, the browser copy is
> dead — do not log in again with that browser session or you will invalidate the pool entry.

## API

Create a key in the panel, then:

```sh
# models
curl http://localhost:8890/v1/models -H "Authorization: Bearer sk-infinall-..."

# chat
curl http://localhost:8890/v1/chat/completions \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-5.5","messages":[{"role":"user","content":"hello"}]}'

# video
curl http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"minimax-h3-max-turbo","prompt":"a cat on a windowsill","seconds":6,"size":"1080p"}'

# poll, then download
curl http://localhost:8890/v1/videos/<id> -H "Authorization: Bearer sk-infinall-..."
curl -L http://localhost:8890/v1/videos/<id>/content -H "Authorization: Bearer sk-infinall-..." -o out.mp4

# image-conditioned video (service downloads the image, then uploads it upstream)
curl http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"minimax-h3-max-turbo","prompt":"the product rotates slowly",
       "imageUrl":"https://example.com/product.jpg","durationSec":6}'
```

Both `prompt` and `input` are accepted; `multipart/form-data`, `application/x-www-form-urlencoded`,
and JSON bodies all parse.

### Image inputs

The upstream accepts images under semantic roles, not frame positions. Supported roles:
`product_visual` (default for every image) and `style_reference`, plus the other input modes
`clone_source`, `narration`, `music_bed`, `voice_sample`, `script_source`, `brand_document`.

Three ways to attach inputs:

```sh
# 1. JSON: one URL
-d '{"prompt":"...","imageUrl":"https://example.com/a.jpg"}'
# 2. JSON: several URLs
-d '{"prompt":"...","imageUrls":["https://example.com/a.jpg","https://example.com/b.jpg"]}'
# 3. multipart: real files, roles optional and positional
curl -F 'prompt=...' -F 'model=...' -F 'files=@a.jpg' -F 'files=@b.jpg' \
     -F 'roles=["product_visual","style_reference"]' ...
```

Rules: at most 10 files, 50 MB each; URLs are fetched server-side with a
private-address blocklist (loopback, link-local, RFC1918, CGNAT) so the gateway cannot be
used to probe internal networks; `roles` must match the file count.

Note: the upstream conditions generation on these images but does not guarantee
frame-exact reproduction — there is no last-frame or multi-keyframe mode upstream.

## Admin API

All admin routes require `Authorization: Bearer <ADMIN_PASSWORD>`. Query-string auth is
deliberately refused so the secret cannot leak through browser history or proxy logs.

| Route | Method | Purpose |
| --- | --- | --- |
| `/api/overview` | GET | Accounts, keys, videos, counters |
| `/api/accounts` | POST | Add an account from a refresh token |
| `/api/accounts/{id}/refresh` | POST | Force a token refresh |
| `/api/accounts/{id}` | DELETE | Remove an account |
| `/api/accounts/release-busy` | POST | Reset stuck `busy` accounts |
| `/api/keys` | POST | Create an API key |
| `/api/keys/{id}/toggle` | POST | Enable / disable a key |
| `/api/keys/{id}` | DELETE | Delete a key |
| `/api/videos` | GET | Video library |
| `/api/logs` | GET | Server log |
| `/api/call-logs` | GET | Per-request call log |
| `/api/settings` | POST | Default model, round-robin, retention, inspection |
| `/api/media-token` | GET | Short-lived token for `/media` playback |
| `/healthz` | GET | Liveness plus counters |

`/media/{id}.mp4` authenticates via `?t=<media token>`, the `media_t` cookie, an API key, or the
admin token — browsers cannot send headers from a `<video>` tag, which is why the query form
exists.

## Notes on the upstream

- Chat answers do not arrive over SSE. The upstream run detail endpoint carries the final
  `content`; the gateway polls it.
- Video creation is two-phase upstream: a project is created, then a plan and quote appear
  asynchronously. The gateway polls for the plan before requesting an estimate.
- Video quality accepts `720p`, `1080p`, `2k`, `4k`; duration is 1–15 s per clip.

## License

MIT — see [LICENSE](LICENSE).
