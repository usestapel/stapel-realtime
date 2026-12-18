# CONFIG.MD — stapel-realtime

Config registry for **stapel-realtime** (`static-scaffold-and-config.md` §2).
One row per configuration key the library reads, its **source** (`env` = the
process environment / the `STAPEL_REALTIME` settings dict), what it is for,
whether it is required, and its default.

stapel-realtime is an **L1 library** — no models, migrations, views or urls.
Since 0.2.0 it does carry a two-Function comm surface (the presence oracle:
`realtime.is_live`, `realtime.live_batch`), and it is still added to
`INSTALLED_APPS` on a host that serves WebSockets, because it carries system
checks and an unregistered check is a comment — as an unregistered Function is
a door nobody can open. A host that only imports the envelope or the
stream-key helpers does not need the app entry.

Every key is read through `realtime_settings`
(`stapel_realtime.conf.AppSettings`, namespace `STAPEL_REALTIME`).
Resolution order per key: `settings.STAPEL_REALTIME` dict → a flat Django
setting of the same name → environment variable → the default below.

The spec (`tasks/stapel-realtime-design.md` §4.1) names two of these axes
`REALTIME_HEARTBEAT_S` and `REALTIME_MAX_REPLAY`; under the fleet's settings
canon a package's keys are unprefixed inside its own namespace, so they are
`HEARTBEAT_S` and `MAX_REPLAY` here. Same axes, canonical spelling.

## stapel-realtime

| Key | Source | Purpose | Required | Default |
|-----|--------|---------|----------|---------|
| HEARTBEAT_S | env | seconds from one server `ping` to the next, advertised to the client in `welcome` as `heartbeat_s`; each tick also re-checks the JWT `exp` and closes 4401 if it has passed. 0 disables both (realtime.W003); an inbound frame meets the `exp` check regardless. Keep it below 30 while clients that ignore `heartbeat_s` are in the field (realtime.W008). A finite number >= 0 (realtime.E004), clamped to 3600. | no | 25 |
| HEARTBEAT_TIMEOUT_S | env | seconds to wait for the client's `pong` before closing 4408 (restarted while a handler holds the dispatcher; at least 1), advertised in `welcome` as `heartbeat_timeout_s`; also the slow-reader limit: frames waiting and none taken for this long closes 4413. A finite number >= 0 (realtime.E004), clamped to 3600. | no | 10 |
| MAX_REPLAY | env | widest resume gap replayed inline on a resumable stream, and the `limit` passed to the module's `get_replay_rows` hook; a wider gap answers a `resync` frame (not an `error`) and the socket stays open. | no | 500 |
| SEND_QUEUE_SIZE | env | outbound frames buffered per socket. Protocol frames wait for room; a signal that finds it full is dropped. | no | 100 |
| AUTHORIZE_CACHE_S | env | seconds an `authorize()` verdict is reused for the same (user, stream) within one socket, and the interval at which an open socket is re-asked uncached — the ceiling on how long a withdrawn right keeps a live stream on paths that do not call `revoke()`. | no | 30 |
| PRESENCE_TTL_S | env | seconds one live session counts for without a refresh — the presence lease the base consumer renews on every heartbeat tick. Must stay above `HEARTBEAT_S` (realtime.W006); 0 disables the registry and `realtime.is_live` then answers "not live" for everyone. | no | 60 |
| ALLOWED_ORIGINS | env | exact origins WITH port that may open a socket; empty disables the guard (realtime.W002), a malformed entry is realtime.E003. | no | [] |
| URL_PREFIX | settings | edge convention socket routes live under (`/ws/<mod>/…`), asserted by realtime.W004. **Not** routed through `realtime_settings` / `AppSettings`: a bare Django setting of the same name is every stapel service's own HTTP mount prefix, so the general flat-setting fallback silently judged sockets against it (fleet-measured — nothing was ever mounted correctly). `stapel_realtime.conf.url_prefix()` reads `STAPEL_REALTIME["URL_PREFIX"]` only; a bare `URL_PREFIX` present without it is realtime.W007, for one release. | no | ws |
| LAYER_SOCKET_TIMEOUT_MIN | env | floor for the redis channel layer's `socket_timeout`; `None` derives it from the layer's `expiry + 10` (realtime.E002). | no | None |

## Settings this library reads but does not own

| Setting | Owner | Why it matters here |
|---------|-------|---------------------|
| `CHANNEL_LAYERS["default"]` | Django Channels | The fan-out backend. Absent → delivery is a silent no-op (realtime.W001). In-memory with more than one worker → realtime.E001. Its `CONFIG.socket_timeout` / `CONFIG.connection_kwargs.socket_timeout` and `CONFIG.expiry` are what realtime.E002 reads. |
| `CACHES["default"]` | Django | Where the presence registry lives. Not through `django.core.cache` directly: `stapel_core.core.fleet_cache` opens a second connection into the same store with a fleet-wide `KEY_PREFIX`, so the service holding the socket and the peer asking "is this user live" compute the same key. A locmem or dummy backend is realtime.W005. |
| `WEB_CONCURRENCY` / `UVICORN_WORKERS` / `GUNICORN_WORKERS` | the ASGI server | How realtime.E001 learns the worker count. |
| the `stapel-core` JWT settings | stapel-core | `build_websocket_application()` installs core's G14 middleware; the socket authenticates with exactly the HTTP token stack. |
| `STAPEL_COMM["SIGNAL_TRANSPORT"]` | stapel-core | Selects the delivery backend for `comm.signal()`. This library registers itself as `"channels"`; the core's default is `"none"`, which makes every `signal()` a silent no-op. An unresolvable value is reported by `stapel_core.comm.E003`. |

## e2e host (not shipped in the wheel)

`e2e/` is the two-worker live harness (`make e2e`), not part of the library.
Its knobs are listed because a config registry that skips the reads it can see
teaches everyone that the registry is optional.

| Key | Source | Purpose | Required | Default |
|-----|--------|---------|----------|---------|
| REALTIME_E2E_DIR | env | scratch directory the driver wipes and recreates each run. | no | /tmp/stapel-realtime-e2e |
| REALTIME_E2E_DB | env | sqlite path both worker processes share. | no | /tmp/stapel-realtime-e2e/db.sqlite3 |
| REALTIME_E2E_REDIS | env | redis URL for the channel layer both workers fan out through. | no | redis://127.0.0.1:6399/0 |
| REALTIME_E2E_HEARTBEAT_S | env | the e2e host's `HEARTBEAT_S`; the driver scales it down for its idle-socket phase. | no | 25 |
| REALTIME_E2E_HEARTBEAT_TIMEOUT_S | env | the e2e host's `HEARTBEAT_TIMEOUT_S`, scaled with it. | no | 10 |
