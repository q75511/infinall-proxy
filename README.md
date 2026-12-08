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

## Video generation

Two generation modes:

**1. Text → video.** Describe the scene in `prompt`:

```sh
curl http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"minimax-h3-max-turbo","prompt":"a cat on a windowsill","durationSec":6}'
```

**2. Image → video.** Attach one or more images; the model animates or styles from them.
The image role decides how it is used:

| Role | Meaning |
| --- | --- |
| `product_visual` *(default)* | the product / subject to animate — the closest thing to first-frame conditioning upstream offers |
| `style_reference` | borrow the look or style of the image, not the subject |

```sh
# via JSON: one image URL (the gateway downloads it for you)
curl http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"minimax-h3-max-turbo","prompt":"the product rotates slowly",
       "imageUrl":"https://example.com/product.jpg","durationSec":6}'

# via JSON: several URLs
curl http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"prompt":"...","imageUrls":["https://example.com/a.jpg","https://example.com/b.jpg"],
       "roles":["product_visual","style_reference"]}'

# via multipart: upload local files directly (roles optional, positional)
curl -X POST http://localhost:8890/v1/videos \
  -H "Authorization: Bearer sk-infinall-..." \
  -F 'prompt=the product rotates slowly' \
  -F 'model=minimax-h3-max-turbo' \
  -F 'durationSec=6' \
  -F 'files=@product.jpg' \
  -F 'roles=["product_visual"]'
```

Then poll and download the finished video:

```sh
curl http://localhost:8890/v1/videos/<id> -H "Authorization: Bearer sk-infinall-..."
curl -L http://localhost:8890/v1/videos/<id>/content -H "Authorization: Bearer sk-infinall-..." -o out.mp4
```

### Video parameters

| Parameter | Values | Default |
| --- | --- | --- |
| `prompt` *(required)* | 5–5000 chars; also accepted as `input` | — |
| `model` | any `type:"video"` id from `/v1/models` | `minimax-h3-max-turbo` |
| `durationSec` | 1–180 (per-clip limits vary by model; longer requests are auto-assembled from clips) | 15 |
| `quality` | `720p` `1080p` `2k` `4k` (2k/4k are local upscales) | `1080p` |
| `ratio` | `16:9` `9:16` `1:1` | `16:9` |
| `fps` | `24` `30` `60` | 30 |
| `variantCount` | 1–4 | 1 |
| `planningEnabled` | `true` = AI plans a multi-shot storyboard | `false` |

Image inputs: at most 10 files, 50 MB each. URLs are fetched server-side with a
private-address blocklist (loopback, link-local, RFC1918, CGNAT); `roles` must match the
number of files.

## Chat

```sh
curl http://localhost:8890/v1/chat/completions \
  -H "Authorization: Bearer sk-infinall-..." \
  -H "Content-Type: application/json" \
  -d '{"model":"claude-sonnet-5.5","messages":[{"role":"user","content":"hello"}]}'
```

`stream: true` returns SSE. Both `multipart/form-data`, `application/x-www-form-urlencoded`,
and JSON bodies parse everywhere.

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

## Friendly links

本项目认可并支持 [LINUX DO 社区](https://linux.do) 的开源分享精神，感谢社区为开发者提供的技术交流平台。
