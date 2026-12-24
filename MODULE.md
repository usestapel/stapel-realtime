# MODULE.md — stapel-realtime

The agent-addressable map of this library: what it provides, every seam a host
or module is meant to reach for, and the things it deliberately refuses to do.
Keep it in the same PR that changes a seam.

`stapel-realtime` is an **L1 library**: no models, migrations, views, urls or
comm surface of its own. One documented deviation — it *is* added to
`INSTALLED_APPS`, because it carries system checks and an unregistered check is
a comment. A host that only imports the envelope or the stream-key helpers does
not need the app entry.

---

## What this library provides

The delivery half of the **Signal** primitive. `stapel_core.comm.signal()` is
the emitter (free, no-op without a backend, importable by every library);
everything the frame touches after that call lives here:

- `deliver(stream_key, frame)` — the v1 backend, registered into the core's
  seam as `"channels"` from `AppConfig.ready()` and selected by the host with
  `STAPEL_COMM["SIGNAL_TRANSPORT"] = "channels"` (the default stays `"none"`,
  which makes `signal()` a silent no-op). The frame the core built is
  forwarded **verbatim**.
- `EphemeralStreamConsumer` — at-most-once fan-out to whoever is watching.
- `ResumableStreamConsumer` — `hello{last_seq}` → `welcome` → replay → live,
  `seq`-deduplicated and gapless per subscription (invariant under
  "Consumer base classes"), with a bounded window and a `resync` verdict
  beyond it.
- Wire envelope v1, published as `schemas/wire/envelope.v1.json`.
- Stream-key parsing and the group names keys map to. The key *canon* is the
  core's (`comm.stream_key`) and is re-exported, never re-implemented — a
  module that only emits must be able to build one without this library.
- A fail-closed `authorize()` seam, and `revoke()` to end a subscription now.
- `build_websocket_application()` — the host's whole WebSocket stack.
- **Presence** — a TTL lease in the fleet-shared cache, written by the base
  consumer on connect / heartbeat / disconnect, read over the bus as the
  `realtime.is_live` and `realtime.live_batch` Functions. The substrate is the
  only place that knows which sockets are open, so the oracle lives here rather
  than in the module that happens to need it first.
- Nine system checks.
- `stapel_realtime.testing` — the Channels test client for module consumers.

**Contract of a Signal** (do not design around anything stronger):

| | guaranteed | not guaranteed |
|---|---|---|
| delivery | only to sockets connected at emit time | delivery at all |
| ordering | within one `stream_key` | across stream keys |
| commit | never precedes the transaction it describes | — |
| history | none — the primitive has no memory | replay, retry, receipts |

> **Client invariant.** State that cannot be recovered by a REST request must
> not travel on a Signal. A signal saves a poll; it does not replace the truth.

---

## Extension points

### Settings (`STAPEL_REALTIME`)

Resolution per key: `settings.STAPEL_REALTIME` dict → flat setting → env →
default. **`URL_PREFIX` is the one exception** — it reads the namespaced
dict only, never a flat `URL_PREFIX` setting (every service's own HTTP
mount collides with that name; `realtime.W007` warns for one release).
Full table with sources in [CONFIG.MD](CONFIG.MD).

| Key | Default | What it customizes |
|---|---|---|
| `HEARTBEAT_S` | `25` | Seconds from one server `ping` to the next, advertised in `welcome` as `heartbeat_s`. **Also** the JWT-`exp` re-check interval — `0` disables both (`realtime.W003`). Keep it below 30 s while clients that ignore `heartbeat_s` are in the field (`realtime.W008`). A finite number of seconds >= 0 (`realtime.E004`), clamped to 3600. |
| `HEARTBEAT_TIMEOUT_S` | `10` | Grace period for the client's `pong` before close 4408 (restarted while a handler holds the dispatcher; at least 1 s), advertised in `welcome` as `heartbeat_timeout_s`, and the slow-reader limit: frames waiting and none taken for this long closes 4413. A finite number of seconds >= 0 (`realtime.E004`), clamped to 3600. |
| `MAX_REPLAY` | `500` | Replay window, and the `limit` handed to `get_replay_rows`. A wider gap answers a `resync` frame. |
| `SEND_QUEUE_SIZE` | `100` | Per-socket outbound buffer. Protocol frames wait for room; a signal that finds it full is dropped. |
| `AUTHORIZE_CACHE_S` | `30` | How long a subscription verdict is reused within one socket. |
| `PRESENCE_TTL_S` | `60` | Presence lease length. Must stay above `HEARTBEAT_S` (`realtime.W006`); `0` disables the registry. |
| `ALLOWED_ORIGINS` | `[]` | Exact origins **with port**. Empty disables the guard (`realtime.W002`). |
| `URL_PREFIX` | `"ws"` | Edge convention for socket routes (`realtime.W004`). Namespaced key only — never a flat `URL_PREFIX` setting (`realtime.W007`). |
| `LAYER_SOCKET_TIMEOUT_MIN` | `None` | Floor for the redis layer's `socket_timeout`; `None` derives it from `expiry + 10` (`realtime.E002`). |

### `authorize()` — the required hook (fail-closed)

Every consumer answers "may this connection watch this stream?" and the base
class's answer is **no**. Two ways to say yes:

```python
# 1. the canonical one, for <mod>:ws:<workspace_id> streams
class RecordingsConsumer(EphemeralStreamConsumer):
    authorizer = WorkspaceCapability("recordings.read")

# 2. anything else — an async callable, or an override
class ConversationConsumer(ResumableStreamConsumer):
    async def authorize(self, scope, stream_key):
        key = parse_stream_key(stream_key)
        return await is_participant(scope["user"].pk, key.scope_id)
```

The hook runs **on connect and again on every `hello`** — subscription and
re-subscription, per substrate §1.6 — with the verdict cached for
`AUTHORIZE_CACHE_S` so a reconnect does not pay a capability round-trip. An
open socket is also re-asked, uncached, every `AUTHORIZE_CACHE_S` seconds (the
heartbeat's interval when the cache is 0), so a right withdrawn by a path that
never calls `revoke()` ends a listening socket within that window. Frame types
a consumer lists in `reauthorize_frames` (its writes) are re-asked uncached
before each handler runs. A failed re-authorization answers
`error{code=unauthorized}` and closes 4403; an authorizer that raises mid-socket
closes 1011 (not terminal — the client reconnects and is asked at the door).

`WorkspaceCapability` asks `require_capability` — the same predicate the HTTP
path uses, with the same 30-second cache — and refuses on every non-answer:
no capability, no user, an unparseable key, a key that is not `ws`-scoped, or
an unreachable workspaces peer.

**Payload minimalism** (review checklist item): content may travel in a frame
only on a stream whose `authorize()` gate equals the right to read that
content. A chat message in `chat:conv:<id>` — yes. A message body on a
workspace-wide stream — no: send the id and a status change, and let REST
apply its per-object checks on the refetch.

### Consumer base classes

`EphemeralStreamConsumer` needs no hooks. `ResumableStreamConsumer` needs two:

| Hook | Contract |
|---|---|
| `async get_server_seq() -> int` | Highest `seq` the module has persisted for this stream. |
| `async get_replay_rows(after_seq, limit) -> Sequence[JournalRow]` | Rows with `seq > after_seq`, ascending, at most `limit`. |

Declarative stream keys: set `module`, `scope_type`, `stream_key_kwarg` (and
optionally `topic`), or override `async get_stream_key()`.

**Delivery invariant (resumable), per subscription.** `welcome` precedes every
journal frame. Every row `get_replay_rows` returns in `(last_seq, server_seq]`
is sent before `replay_done`, exactly once. After it, journal frames go out
once each, in ascending `seq`. Nothing follows a `kick`. How the class keeps
it:

- The socket joins the group at accept, so live frames can arrive before the
  `hello` is handled. They are not sent: under store-first their rows are in
  the journal the replay reads. Only the highest such `seq` is remembered; if
  the replay read did not reach it (a lagging replica), a journal read up to
  it follows `replay_done`.
- The cursor is what the client named in `hello` (also on a re-hello), raised
  to `server_seq` once the replay or the `resync` is out. It never moves on a
  frame the client did not get. A `last_seq` above `server_seq` answers
  `resync` (negative `gap`) and the cursor becomes `server_seq`.
- A live frame with `seq > cursor + 1` first reads `(cursor, seq)` from
  `get_replay_rows` and sends those rows as `live`. That happens only for a
  frame that arrives out of order, after a lost fan-out, or after a `seq` used
  without a fan-out on this stream; numbers a journal frees (chat's `rev_seq`
  after an edit) sit below the cursor and cost nothing. Reads are per socket.
  A range wider than `MAX_REPLAY` answers `resync`; a failed read closes 1011.
- Outbound, one queue (`SEND_QUEUE_SIZE`) and one writer:
  - **Paced** (the producer waits for room): every frame `send_frame` builds:
    `welcome`, `replay`, `replay_done`, `resync`, `live`, `pong`, and the
    heartbeat's `ping` (one at a time). A resume of up to `MAX_REPLAY` rows,
    and the live frames behind it, reach a slow but moving reader whole.
  - **Lossy** (dropped when the queue is full): signals and protocol errors.
    A signal is at-most-once by contract and the truth is behind REST; making
    a signal flood wait would stall journal delivery behind it.
  - **Final**: `kick` and the `error{unauthorized}` before 4403. Producers
    stop, frames queued but not taken are discarded, the final frame goes
    next, and the writer sends nothing after it.
  - **The one slow-reader rule**: frames are waiting and the writer has taken
    none for `HEARTBEAT_TIMEOUT_S` -> close 4413. Any close ends every wait.
- Liveness: see "Heartbeat and the client's liveness window" below.
- A `revoke` is a group event, handled after an in-flight `hello` finishes
  (at most the rest of a `MAX_REPLAY` replay on the wire; the periodic
  re-authorization, every `AUTHORIZE_CACHE_S`, does not wait for it). What
  the user then gets: the frames already taken by the writer, the `kick`,
  close 4410.

**Precondition (the module's).** A row is visible to `get_replay_rows` before
any higher `seq` is fanned out: `seq` allocation is serialized with the
commit, as chat's row lock on `Conversation.last_seq` held to the commit
does. Otherwise: writer A allocates 2, writer B allocates 3 and commits and
fans out first; this socket reads `(1, 3)` from the journal, finds nothing,
moves its cursor to 3, and row 2 (committed a moment later) is dropped as
already covered: lost to this subscription until the client reconnects.

**Limit.** A lost fan-out of the newest row is recovered only by the next
frame on the stream or by a reconnect; there is no periodic catch-up.

A client that never sends `hello` therefore receives signals but no journal
frame. Pinned by `tests/test_replay_ordering.py` on the in-memory and the
Redis layer.

**Store-first is the module's job**, not something the base class can enforce:
write the row, then `deliver_frame(...)` on commit. Then a dropped socket costs
nothing, because the journal — not the transport — is the durable thing.

### Heartbeat and the client's liveness window

The server's half and the client's half of liveness are one contract:

- **Cadence.** Every `HEARTBEAT_S` seconds, measured from tick to tick, the
  socket re-checks the token's `exp`, renews the presence lease and sends a
  `ping`, unless the previous one is still unanswered (one ping pending at a
  time). The pong never moves the next tick: an idle socket carries one
  frame per `HEARTBEAT_S`. The first tick falls at a random point in
  `[HEARTBEAT_S / 2, HEARTBEAT_S]` after connect so a reconnect wave does not
  ping in step; the dead-peer bound below holds from connect as well. The
  presence write runs after the ping and beside the loop: a slow or failing
  cache never delays or skips a ping.
- **Values.** `HEARTBEAT_S` and `HEARTBEAT_TIMEOUT_S` are finite numbers of
  seconds >= 0 (`realtime.E004`), clamped to 3600 s (`conf.HEARTBEAT_MAX_S`);
  `welcome` always carries valid JSON numbers.
- **Pong deadline**, on its own clock: `HEARTBEAT_TIMEOUT_S` (at least 1 s)
  from the moment the `ping` left the queue, so a slow wire does not count
  against the client; restarted once the dispatcher is free, because a pong
  is handled only between two handlers (a long replay or a slow journal read
  holds it). Missed: close 4408 — on an idle socket at most
  `HEARTBEAT_S + HEARTBEAT_TIMEOUT_S` after the last pong. A dead reader with frames waiting is closed 4413 by
  the stall watch instead.
- **Advertised.** `welcome` carries `heartbeat_s` (the ping period; `0` =
  no pings, so silence proves nothing) and `heartbeat_timeout_s` (the grace
  as enforced), on both consumers (`welcome_payload(**fields)` builds it for
  a subclass that sends its own `welcome`). Older servers omit both.
- **Client side.** A client counts any frame as proof of life and drops the
  socket after a silence longer than its window. **Invariant: the server's
  ping period is below the client's window, with room for latency.** A
  client sizes the window from the advertised values,
  `heartbeat_s * 1.5 + heartbeat_timeout_s` (47.5 s with the defaults), and
  falls back to its compiled-in 25 s + 10 s = 35 s before the first
  `welcome` and against an older server. `realtime.W008` warns when
  `HEARTBEAT_S` + 5 s reaches those 35 s. A client's own liveness drop should
  close with a code and reason of its own (not 1000), so the server log can
  tell it from a closed tab.

### Presence (`realtime.is_live`, `realtime.live_batch`)

The comm surface, and the only one this library has. There is **no HTTP route**
— it has no views, no urls and no gate registry — so a peer asks the way it
asks any Function.

```python
from stapel_core.comm import call

call("realtime.is_live", {"user_id": "…"})
# -> {"live": True, "sessions": 2, "last_seen": "2026-09-05T…+00:00"}

call("realtime.live_batch", {"user_ids": [...]})   # ≤ 100, every id comes back
# -> {"users": {"…": {"live": …, "sessions": …, "last_seen": …}}}
```

Both take an optional `"family"` — the module segment of the stream key — to
ask "live on `chat`" rather than "live anywhere". Unguarded, like the rest of
the fleet's read family: the bus is a trusted boundary and *who may ask* is the
caller's deployment policy. The answer never names a stream, only a family, so
it cannot leak which conversation someone is in.

In-process, `stapel_realtime.is_live` / `live_batch` give the same answer;
`presence.record_connect` / `record_heartbeat` / `record_disconnect` are the
write side, for a host serving a socket this library's consumers do not.

### Transport (`deliver`)

The core's seam is `transport(stream_key, frame)`, called after the emitting
transaction commits, allowed to fail, and expected to fan out and return
rather than wait on any client. `deliver` implements exactly that and is
registered under `"channels"`; `register_transport()` is public for a host
that builds app config by hand. Replace the axis with a dotted path to move
Signal onto another bus (NATS `stapel.ws.*` is the anticipated microservice
value — not v1).

### Host assembly

`build_websocket_application(patterns=None, http_application=None, allowed_origins=None, authenticate=True)`
builds `OriginGuard(JWTAuthMiddlewareStack(URLRouter(patterns)))`. With no
patterns it discovers `<app>.routing.websocket_urlpatterns` from
`INSTALLED_APPS`. `OriginGuard` is usable standalone for a host composing its
own stack.

A browser passes its token as `new WebSocket(url, ["bearer", token])`. Both
consumers answer the handshake with the offered scheme name, never the token.
The single-value form `["bearer.<token>"]` gets no subprotocol back, so it
works only for clients that do not require one.

In a consumer that overrides `accept()`, a host's `subprotocol=` wins over the
auth scheme. A browser then needs the host's value to be one the client
offered.

### Frame types

Eleven names are reserved fleet-wide by the core (`comm.signals.RESERVED_FRAME_TYPES`)
and the core refuses to let a signal type claim one: a signal travels under
**its own** type in the same `type` field, so the reserved list is what keeps a
courtesy frame from being read as protocol. What this substrate emits:
`welcome`, `replay`, `replay_done`, `live`, `resync`, `kick`, `error`, `ping`,
`pong`; it accepts `hello`, `ping`, `pong`. `ephemeral` stays reserved and
unused — a signal wears its own name.

Frame kind is **structural**: `seq` present ⇒ journal (`replay`/`live`), absent
⇒ ephemeral. There is no mode flag to get wrong.

The two sets are **equal** as of core 0.33.2, and a test asserts that in both
directions: either half growing a frame type the other does not know is a wire
break, and that is where it surfaces.

### Close codes

| Code | Name | Meaning |
|---|---|---|
| 4400 | `protocol_error` | Repeated non-envelope frames |
| 4401 | `unauthenticated` | No/invalid/expired token at handshake, token claims without `exp`, or `exp` passed mid-socket (closed at the next heartbeat tick or on the next inbound frame, which is not processed) |
| 4403 | `forbidden` | `authorize()` said no (at connect, or on a re-check mid-socket), or core's handshake refused the `Origin` |
| 4404 | `stream_unknown` | The URL did not resolve to a servable stream |
| 4408 | `heartbeat_timeout` | No `pong` in the window |
| 4410 | `revoked` | Rights withdrawn while connected (a `kick` frame precedes it) |
| 4413 | `overflow` | Client too slow: frames waiting and none taken for `HEARTBEAT_TIMEOUT_S` |
| 4503 | `data_home_unavailable` | Tenant data home unresolvable (L2+ isolation) |

Terminal close codes, `TERMINAL_CLOSE_CODES`: `4403`, `4404`, `4410` — a client
must not retry them with the same credentials. `4401` is not terminal: refresh
the token and reconnect.

### System checks

| Id | Level | Fires when |
|---|---|---|
| `realtime.E001` | error | In-memory channel layer with >1 worker — the fan-out cannot cross processes |
| `realtime.E002` | error | Redis layer `socket_timeout` below the floor — kills a consumer parked in `BZPOPMIN` |
| `realtime.E003` | error | An `ALLOWED_ORIGINS` entry that is not `scheme://host[:port]`, so it can never match |
| `realtime.E004` | error | `HEARTBEAT_S` or `HEARTBEAT_TIMEOUT_S` is not a finite number of seconds >= 0 (`NaN`, `inf`, negative, a string, a bool). A socket served anyway runs on that key's default; `welcome` never carries a non-finite value |
| `realtime.W001` | warning | No channel layer configured — delivery is a no-op |
| `realtime.W002` | warning | Empty `ALLOWED_ORIGINS` — the origin guard is off |
| `realtime.W003` | warning | `HEARTBEAT_S = 0` — no liveness *and* no `exp` re-check |
| `realtime.W004` | warning | A socket route outside `/<URL_PREFIX>/<module>/…` |
| `realtime.W005` | warning | The default cache is locmem or dummy — presence is per-process, or stored nowhere |
| `realtime.W006` | warning | `PRESENCE_TTL_S` is 0, or `HEARTBEAT_S` is not below it — the lease expires between two beats |
| `realtime.W007` | warning | A bare `URL_PREFIX` Django setting is present and `STAPEL_REALTIME['URL_PREFIX']` is not — one-release pointer to the retired fallback |
| `realtime.W008` | warning | `HEARTBEAT_S` + 5 s reaches 35 s, the silence window a client uses before it reads `welcome`'s `heartbeat_s` — such a client reconnects every period |

---

## Anti-patterns

- **An open `authorize()`.** Returning `True` "for now" is the leak this
  library's fail-closed default exists to prevent. If a stream is genuinely
  public, say so in a named authorizer whose name says it.
- **Content on a wide stream.** See payload minimalism above.
- **Treating a Signal as durable.** No history, no retry, no receipts. If the
  module needs durability it belongs in the module's model, and the stream
  becomes resumable.
- **Delivering Actions to the browser as-is.** The outbox retries for five
  minutes; a five-minute-late "typing…" is worse than nothing. The canonical
  bridge is an `@on_action` subscriber that calls `signal()`.
- **Client→server writes over the socket.** Writes are REST/Function. (Chat's
  `send` frame is a legacy exception migrating as-is.)
- **A hand-written `asgi.py`.** Three of those are why the fleet had three
  different auth stacks and three close-code sets.
- **A second WebSocket implementation.** A human in a browser is this library;
  our own process is an application protocol that owes an answer to "why not a
  Function or a Task".
- **`os.getenv` at import time** for any of the settings above — use
  `realtime_settings`, which resolves at call time.

---

## App-layer override vs upstream contribution

The litmus: *would you need a monkeypatch or an edit inside this package?* →
upstream. *A setting, a subclass or a different authorizer is enough?* →
app-layer.

**App-layer**: a custom authorizer; a consumer subclass with extra frame
handlers (`frame_handlers()` is a dict a subclass extends); a different replay
source; tuned timeouts and window sizes; a bespoke `OriginGuard` allowlist.

**Upstream**: a new envelope field or frame type (versioned contract); a new
close code; a transport other than Channels that other modules would share;
anything that would otherwise be a `stapel_realtime.consumers` monkeypatch.
