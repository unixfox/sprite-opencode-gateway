# sprite-opencode-gateway

Run an [opencode](https://opencode.ai) server in a [Fly.io Sprite](https://docs.fly.io/sprites/)
that only runs while you use it, behind a stable public URL. It works with the
opencode CLI, the web UI, and the desktop and Android apps.

The gateway runs in Kubernetes. It accepts opencode traffic, wakes the sprite on
demand through the Sprites API, proxies to `opencode serve` inside the sprite,
and lets the sprite go back to sleep when nothing is happening.

```
CLI / web UI / app ──https──▶ gateway (k8s) ──Sprites API websocket tunnel──▶ opencode serve :8080 (sprite)
```

## How it works

**Filtering.** The gateway decides whether a request is real opencode traffic
before it touches the sprite, so scanners and random requests never wake it
(or cost money):

| Request | Asleep | Awake |
|---|---|---|
| `Authorization: Basic opencode:<server password>` | wake + proxy | proxy |
| Basic auth or `opencode_session_*` cookie with a known session token | wake + proxy | proxy |
| Well-formed, unexpired, not-yet-seen token (e.g. after a gateway restart) | wake + proxy, rate limited, then remembered | proxy |
| `/auth/connect/<code>` minted via `/_gateway/pair` | wake + proxy, token learned | proxy |
| Wrong password or expired token | local 401 | local 401 |
| Anonymous `GET /` | landing page | proxied web UI |
| Anything else | 404 | 404 (or the web UI's static files for anonymous GETs) |
| CORS preflight | answered locally | proxied |

Session tokens are learned by watching opencode's responses (`/auth/connect`
redemptions, and 200 vs 401 replies), so the gateway never needs opencode's
signing key.

**Waking ("on").** The upstream is the Sprites
[TCP proxy websocket](https://docs.fly.io/sprites/api) (`/v1/sprites/{name}/proxy`).
Connecting to it resumes a paused sprite. The gateway then health-checks
`/api/info`. If opencode doesn't answer, it checks the `opencode` sprite
service via the Services API and starts it, or reprovisions it. Resuming a
paused sprite takes about 0.6 s; a cold sprite takes a few seconds more.

**Staying awake.** While awake, the gateway holds one event-stream connection
to opencode (open connections keep a sprite running). It polls
`/api/session/active` every `BUSY_POLL_INTERVAL`. The sprite stays up while any
session is running, **even with no client connected**: start a long task from
your phone, close the app, and it keeps going.

**Sleeping ("off").** Once nothing has happened for `IDLE_TIMEOUT` (no
in-flight requests, no client websocket traffic, no running sessions), the
gateway closes every upstream connection. The sprite then pauses on its own
after about 30 s. Sprites have no explicit "stop" call; an idle sprite pauses
and stops billing for CPU and memory. Set `STOP_SERVICE_ON_SLEEP=true` to also
stop the opencode service.

**Long-lived clients.** Web and app clients keep an SSE stream
(`/api/event`) open. When the sprite sleeps, the gateway keeps the *client*
side of that stream open with heartbeats ("parked") instead of cutting it,
so open tabs don't reconnect and wake the sprite. On the next real request
the gateway wakes the sprite, re-attaches every parked stream (dropping the
duplicate `server.connected` event), and only then forwards the request, so no
events are missed. PTY websockets are cut on sleep; opencode's persistent PTYs
reconnect.

**Caveats.**

- A session that is waiting for you (a permission prompt or a question) is not
  "running", so the sprite can sleep while it waits. Answering wakes it.
- `opencode run` interrupts its session when the CLI process exits. For work
  that should outlive the client, use the TUI, web UI or app, which drive
  sessions over the API.

## Using it

Pairing links are minted by opencode inside the sprite, through the gateway:

```sh
# Prints a one-time link and a QR code (user "opencode", the server password)
curl -u opencode:$OPENCODE_PASSWORD https://opencode.example.com/_gateway/pair
```

You can also open `https://opencode.example.com/_gateway/pair` in a browser
(Basic auth prompt) to get the link and a QR code.

- **Android or desktop app:** scan the QR code or open the link.
- **Browser:** open the link. It sets the session cookie and opens the web UI.
- **CLI:**
  ```sh
  export OPENCODE_PASSWORD=...   # the server password, or a paired token:
  # export OPENCODE_PASSWORD=$(curl -s -H 'Accept: application/json' <link> | jq -r .token)
  opencode --server https://opencode.example.com /home/sprite/myproject
  opencode --server https://opencode.example.com --session <id> /home/sprite/myproject
  ```
  The CLI sends its working directory to the server, so pass a directory that
  exists **in the sprite**.

Other endpoints (same auth): `GET /_gateway/status`, `GET /_gateway/wake?next=/`,
`POST /_gateway/sleep`, and `GET /_gateway/healthz` (no auth, for probes).

Provider credentials live in the sprite. Either use the web UI or app
(Settings → providers), or run
`fly sprites console -s opencode` and then `~/.opencode/bin/opencode auth login`.
The free `opencode/*` models work out of the box.

## Configuration

| Variable | Default | |
|---|---|---|
| `PUBLIC_URL` | (required) | Public https URL, used in pairing links |
| `OPENCODE_PASSWORD` / `_FILE` | (required) | opencode server password, set on the sprite service |
| `SPRITES_TOKEN` / `_FILE` | (required) | Sprites API token |
| `SPRITE_NAME` | `opencode` | Created if missing |
| `SPRITE_SERVICE` | `opencode` | Sprite service running `opencode serve` |
| `OPENCODE_VERSION` | `2.4.1` | Installed via `https://opencode.ai/v2/install` |
| `OPENCODE_PORT` | `8080` | |
| `OPENCODE_DIR` | `/home/sprite` | Working directory of `opencode serve` |
| `OPENCODE_SERVICE_ENV_<NAME>` | | Extra env for opencode in the sprite (`OPENCODE_SERVICE_ENV_FOO=bar` → `FOO=bar`) |
| `CORS_ORIGINS` | | Extra allowed origins, comma separated (passed to `opencode serve --cors`) |
| `IDLE_TIMEOUT` | `10m` | |
| `WAKE_TIMEOUT` | `2m` | |
| `BUSY_POLL_INTERVAL` | `20s` | |
| `SETUP_ON_START` | `true` | Create the sprite, install opencode, and create or update the service at startup |
| `STOP_SERVICE_ON_SLEEP` | `false` | |
| `LISTEN_ADDR` | `:8080` | |
| `LOG_LEVEL` | `info` | `debug` for verbose logs |
| `UPSTREAM_URL` | | Proxy to a plain opencode server instead of a sprite (testing) |

`sprite-opencode-gateway setup` runs the provisioning once and exits.

### Ingress

The gateway is just HTTP. Behind ingress-nginx, raise the timeouts so event
streams and websockets aren't cut, and disable buffering:

```yaml
nginx.ingress.kubernetes.io/proxy-read-timeout: "3600"
nginx.ingress.kubernetes.io/proxy-send-timeout: "3600"
nginx.ingress.kubernetes.io/proxy-buffering: "off"
nginx.ingress.kubernetes.io/proxy-body-size: "0"
```

Run **one replica**: the wake/sleep state and learned tokens are in memory.

## Development

```sh
go test -race ./...
# against a local opencode server instead of a sprite:
UPSTREAM_URL=http://127.0.0.1:4096 PUBLIC_URL=http://127.0.0.1:8080 OPENCODE_PASSWORD=... go run .
```
