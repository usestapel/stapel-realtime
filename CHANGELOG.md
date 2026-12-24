# Changelog

All notable changes to stapel-realtime are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Pre-1.0 semver: **minor = breaking**, patch = compatible.

## [Unreleased] — patch

### Fixed — a browser can authenticate with a subprotocol token

`new WebSocket(url, ["bearer", token])` could not connect: the server accepted
the token but selected no subprotocol, and a browser fails such a handshake.
Both consumers now answer with the offered scheme name (`bearer`,
`authorization`, `access_token`, `jwt` or `token`), never the token. A
handshake that offers none of these is answered without a subprotocol, as
before. The single-value form `["bearer.<token>"]` still authenticates but gets
no subprotocol back, so a browser has to use the pair. A `subprotocol=` that a
host's `accept()` override passes wins over the scheme name.

Known limits:

- A browser cannot read the close code of a handshake refused before accept; it
  sees 1006.
- The new step in `e2e/run_e2e.py` has not been executed (it needs docker).
- The Redis tests were not run locally for this change.

## [0.3.1] — 2026-12-18

### Fixed — an idle socket no longer reconnects about every 60 seconds

The heartbeat waited out the whole pong grace after every ping, answered or
not, before it slept again, so the server pinged every `HEARTBEAT_S +
HEARTBEAT_TIMEOUT_S` (35 s with the defaults, in every release since 0.1.0).
The web and KMP clients count any frame as proof of life and give up after
exactly that much silence, so an idle connection was dropped and
re-established about every 60 s, each time a `hello` and a replay per open
stream. Measured on an idle socket: the base drops every 60.0 s; this branch
holds one connection for 210 s with pings every 25 s. Ping to ping with a 0.4 s
beat and the 1 s grace was 1.40 s on 0.3.0 and is 0.40 s now, on the in-memory
and the Redis layer.

- Pings go out every `HEARTBEAT_S`, from ping to ping. The pong deadline runs
  on its own clock: a missing pong still closes 4408 `HEARTBEAT_TIMEOUT_S`
  after the ping left the queue, the deadline still restarts while a handler
  holds the dispatcher, one ping is pending at a time (a tick that finds the
  previous one unanswered sends none), and a ping still waits for room in the
  queue. A client that stops answering is now closed within `HEARTBEAT_S +
  HEARTBEAT_TIMEOUT_S` of its last pong (it used to take up to twice that).
  The first ping falls at a random point in `[HEARTBEAT_S / 2, HEARTBEAT_S]`
  after connect, so a reconnect wave does not ping in step; that bound holds
  from connect as well.
- The presence lease is renewed after the ping, beside the loop: a slow or
  failing cache no longer delays or skips a ping.

### Added — `welcome` advertises the heartbeat terms

- `welcome` carries `heartbeat_s` (the ping period, 0 when the server sends
  no pings) and `heartbeat_timeout_s` (the pong grace, as enforced), on both
  consumers. Additive: clients that do not know the fields ignore them. A
  client can size its silence window from them (`heartbeat_s * 1.5 +
  heartbeat_timeout_s`) instead of from a compiled-in default, so a
  deployment that changes `HEARTBEAT_S` keeps its clients connected.
  `BaseStreamConsumer.welcome_payload(**fields)` builds the payload for a
  subclass that sends its own `welcome`.
- `realtime.E004` (error): `HEARTBEAT_S` and `HEARTBEAT_TIMEOUT_S` must be
  finite numbers of seconds >= 0 (a bool is not a number). Values are clamped
  to 3600 s; a non-finite or invalid value falls back to the key's default, so
  `welcome` never carries `Infinity` or `NaN`.
- `realtime.W008` warns when `HEARTBEAT_S` plus a 5 s margin reaches 35 s, the
  window the shipped clients use until they read the advertised values.

## [0.3.0] — 2026-12-17

### Changed (breaking) — a resumable socket sends no journal frame before `hello`

- A client receives `replay`/`live` frames on a resumable stream only after it
  says `hello`; signals still flow before it. The browser and KMP clients
  already send `hello` on every open. A client or a test that opens a
  resumable socket and waits for a journal frame without `hello` now waits
  forever: send `hello{last_seq}` first (`StreamClient.hello()` in
  `stapel_realtime.testing`, or send `hello` and read through `replay_done`
  when signals may arrive first).
- A module must meet a precondition it was already expected to meet: a row is
  visible to `get_replay_rows` before any higher `seq` is fanned out, i.e.
  `seq` allocation is serialized with the commit (see MODULE.md). Where it is
  not, a row committed after a higher one was fanned out can still be lost to
  an open subscription.
- `hello` with a `last_seq` above the journal's `server_seq` (a restored or
  truncated journal, another stream's cursor) answers `resync` with a
  negative `gap`, instead of silently dropping live frames up to `last_seq`.

### Fixed — a resumable socket no longer loses a row published while it subscribes

A socket joins its stream's group when it is accepted, before the client's
`hello` is handled. A journal frame fanned out in that window was sent live
ahead of `welcome`, and its `seq` became the dedup cursor, so the replay
skipped every older row the client did not have: a room that received two
rows while a client connected showed only the newer one until a page reload.
`ResumableStreamConsumer` now guarantees, per subscription:

- `welcome` precedes every journal frame. A frame fanned out before the
  `hello` is not sent; its row is already in the journal the replay reads,
  and only its `seq` is remembered so that a replay read that missed it is
  followed by a journal read.
- Every row the journal holds in `(last_seq, server_seq]` is sent before
  `replay_done`, exactly once.
- After `replay_done`, frames go out once and in ascending `seq`. A live frame
  that skips past the cursor first reads the skipped range from the journal
  (`get_replay_rows`), so a fan-out that overtook an older one, or an older
  one lost on the bus, is recovered when that later frame arrives. A range
  wider than `MAX_REPLAY` answers `resync`; a failed read closes 1011 so the
  client resumes from its own cursor.
- A repeated `hello` on an open socket replays from the `last_seq` it names.
- A `revoke` still wins: nothing follows the `kick`.

A gap read happens only when a live frame arrives out of order, after a lost
fan-out, or after a `seq` used without a fan-out on this stream. Numbers a
journal frees (chat's `rev_seq` after an edit) sit below the cursor and cost
nothing. Reads are per socket: one reordered frame on a stream with 50 open
sockets is 50 reads.

Not covered: a lost fan-out of the *last* row is recovered only by the next
frame on the stream or by a reconnect; there is no periodic catch-up.

### Changed — one slow-reader rule; protocol frames wait, signals drop

- 4413 now means: frames are waiting and the writer has taken none for
  `HEARTBEAT_TIMEOUT_S`. It used to mean "the queue filled once", which
  closed a slow but healthy reader, and closed a flooded one at once; a
  stalled reader is now closed after `HEARTBEAT_TIMEOUT_S` (10 s by default).
- Every frame `send_frame` builds waits for room in the queue (`welcome`,
  `replay`, `replay_done`, `resync`, `live`, `pong`, `ping`). Signals and
  protocol errors are dropped when the queue is full: signals are
  at-most-once by contract. A `kick` (and the `error` before 4403) discards
  the frames still queued and goes next; nothing follows it.
- The pong deadline runs from the moment the `ping` left the queue and
  restarts while a handler holds the dispatcher, so a long replay or a slow
  journal read is not a 4408. One ping at a time.

### Fixed — a resume of 99 rows or more no longer closes 4413 with nothing sent

The replay queued every frame without waiting for the writer, so `welcome`,
the rows and `replay_done` overflowed the per-socket queue
(`SEND_QUEUE_SIZE`, 100) at 99 rows: the socket closed 4413 before a single
frame reached the wire, and the client reconnected with the same cursor
forever. On a slow link the live frame or the heartbeat `ping` right after a
long replay found the queue full and closed it the same way; with
`HEARTBEAT_S` at its default a replay longer than about 25 s on a slow link
could not finish. All of these now wait for the writer (above).

### Fixed — an `exp` that can never pass no longer admits a socket for good

- Only a finite number is an `exp`. NaN and infinity compared as "not yet"
  forever, and a numeric string (`"nan"`, `"inf"`, `"1e30"`) was parsed and
  admitted, so such claims gave a socket with no end. They now fail closed
  (4401 at connect), as missing or non-numeric `exp` already did. Claims from
  core's JWT middleware always carry an integer `exp` and are unaffected.
- Frames already in flight after the expiry close no longer each send another
  4401 close and log line; the first one closes, the rest are dropped.

## [0.2.4] — 2026-12-02

### Fixed — an accepted socket now really closes 4401 when its token expires

The heartbeat compared `scope["stapel_claims"]["exp"]` with the clock, but
core's JWT middleware delivered claims without `exp` before stapel-core
0.100.0, so the check never fired and a socket outlived its token for as long
as the connection held. The tests that covered it injected hand-written claims
and passed against the broken core. A new test mints a real token with core's
token API, admits it through `build_websocket_application()` (core's real
middleware) and asserts the close; it fails on core 0.99.8 and passes on
0.100.0.

- The `stapel-core` floor is `>=0.100.0` (the core that stamps `exp`/`iat`).
- Token claims without a usable `exp` fail closed (4401 at connect). A scope
  with no `stapel_claims` at all (a host that authenticated the socket without
  a token) has nothing to expire and is unchanged.
- An expired token is refused at connect even when the handshake let it
  through, and an inbound frame from an expired token closes the socket 4401
  without being processed — checked before `receive_json`, so a subclass's
  own `receive_json` never sees it.
- The heartbeat re-checks `exp` after the pong window too, so an expired socket
  is closed within one `HEARTBEAT_S` or `HEARTBEAT_TIMEOUT_S`, whichever is
  next. No leeway: expired when `exp <= now`, the handshake verifier's rule.
- `stapel_realtime.testing.open_stream()` without `claims` now stands for a
  token valid for another hour; `claims={}` is refused.

**Upgrade note.** 4401 mid-socket is now real. Clients must treat it as "refresh
the access token, then reconnect" (it is not terminal), and should refresh
before `exp` rather than wait for the close. A reconnect with the expired token
is refused 4401 at the handshake.

## [0.2.3] — 2026-10-22

### Fixed — an open socket loses its stream when its access goes

`authorize()` was asked at connect and on `hello` only; the heartbeat never
asked again. A subscriber who never re-sent `hello` kept receiving after
losing access unless the module called `revoke()` on every path that withdraws
it, while `AUTHORIZE_CACHE_S` was documented as the ceiling on that window.
Now every open socket is re-asked, uncached, every `AUTHORIZE_CACHE_S` seconds
(the heartbeat's interval when the cache is 0): a "no" answers
`error{code=unauthorized}` and closes 4403; an authorizer that raises closes
1011, which is not terminal, so the client reconnects and is asked at the door.

### Added — `reauthorize_frames`

A consumer lists its write frame types in `reauthorize_frames`; each such frame
re-asks `authorize()` uncached before its handler runs, so a write stops at the
next frame after access is withdrawn by any path, not at the next reconnect.

### Fixed — the docs name the terminal close codes the code has

MODULE.md, CONFIG.MD, llms.txt and the 4403 row now say what the code does:
terminal codes are 4403, 4404, 4410 (4401 means refresh the token and
reconnect); 4403 also covers a refused origin and access lost mid-socket; a
resume gap wider than `MAX_REPLAY` answers a `resync` frame, not
`error{code=resync}`. A test pins every "terminal" sentence in the docs to
`TERMINAL_CLOSE_CODES`.

## [0.2.2] — 2026-10-15

Patch: `CONFIG.MD` declared `URL_PREFIX` with source `namespace only`, which
stapel-core's `parse_config_md` rejects (accepted: `env|vault|settings`), so
`manage.py check` crashed for any project that selects this library. The row
now says `settings`. The `stapel-core` floor is `>=0.92.1`, the first release
whose parser knows `settings`. A test parses the library's own `CONFIG.MD`.

## [0.2.1] — 2026-09-06

### Fixed — realtime.W004 was judging sockets against the wrong prefix

`STAPEL_REALTIME["URL_PREFIX"]` fell through `AppSettings`'s general
flat-setting fallback to the bare Django setting `URL_PREFIX` — which every
stapel service already defines as its own HTTP mount (`"chat/"`, ...), not a
websocket prefix. With no namespaced value set, `realtime.W004` had been
silently checking `ws/chat/inbox` against `chat/` on every deployment, so
nothing was ever mounted from the value operators thought they had set.

`stapel_realtime.conf.url_prefix()` now reads `STAPEL_REALTIME["URL_PREFIX"]`
only, defaulting to `"ws"`, and never falls back to the bare name; a new
`realtime.W007` warns for one release when a deployment still has only the
bare setting present, naming both keys, before the fallback wording is
removed for good.

## [0.2.0] — 2026-09-05

### Added — the fleet can finally ask "is this person watching right now?"

The calls thread filed the gap and worked around it in the client: with nothing
in the fleet able to answer whether a user has a live realtime session, the
incoming-call push went out **unconditionally**, and every client carried the
job of suppressing a banner for a call it was already ringing in-app. A
workaround on the wrong side of the wire, in every client, forever.

`stapel-chat` had presence first, and it is the shape of the gap rather than
the answer: it counts *chat* sockets, it is a Postgres row, and it is
module-private — so a person on a video or notifications socket with no chat
tab open reads as offline to everyone who asks. The oracle belongs in the
substrate, because the substrate is the only thing that knows every open
socket.

- **A presence registry, written by the consumer.** `BaseStreamConsumer` now
  records a session on connect (after `accept()` — a refused socket never
  happened), renews it on every heartbeat tick, and drops it on disconnect.
  Keyed by user; the session id is the Channels channel name, so two tabs are
  two sessions and one person. Sessions carry their **stream family** (the
  module segment of the stream key), so a caller can ask "live on chat" as
  easily as "live anywhere".
- **No table.** It is a TTL lease in the cache. A live count alone leaves a
  user online forever when a worker is killed mid-socket; the lease is what
  makes that session stop counting one `PRESENCE_TTL_S` later without anyone
  running its `disconnect`. Expiry is enforced twice — as the entry's cache
  timeout and again per session on read.
- **Fleet-shared, not service-shared.** The write goes through
  `stapel_core.core.fleet_cache`, never `django.core.cache`: every service sets
  its own `KEY_PREFIX`, and the service holding the socket is not the service
  deciding whether to send the push. Written through the ordinary connection
  the oracle would answer "no" from every peer — the exact per-service illusion
  that mechanism was extracted to end. This is why the `stapel-core` floor
  moves from 0.33.2 to **0.45.0**.
- **Two comm Functions**, with schemas under `schemas/functions/`:
  `realtime.is_live {user_id, family?}` → `{live, sessions, last_seen}` and
  `realtime.live_batch {user_ids (≤100), family?}` → `{users: {id: {…}}}`.
  Every id supplied comes back, including one nobody has ever seen — an absence
  must never be mistaken for an answer. In-process, `stapel_realtime.is_live` /
  `live_batch` give the same result.
- **No HTTP route.** This library has no views, no urls and no gate registry,
  and a substrate that invents an HTTP surface for one read would be the first
  of several. A peer asks over the bus, like it asks every other Function.
- **It fails to "not live".** A disabled registry, an unreachable cache, a
  corrupt document: `live: false`, nothing raises, nothing closes a socket. A
  caller gating a push on it falls back to sending unconditionally — which is
  precisely today's behaviour, so a broken oracle makes nothing worse.
- **`realtime.W005`** — the default cache is locmem (presence lives inside one
  process, so every peer answers "no" while the socket is open) or dummy (it
  answers "no" for everyone, always). A warning, not an error: on a single
  process both answers are in fact correct.
- **`realtime.W006`** — `PRESENCE_TTL_S` is 0 (the registry is off and the
  Functions say so), or `HEARTBEAT_S` is not below it. The heartbeat is what
  renews the lease; with the beat at or above the TTL a perfectly healthy
  socket lets its own lease expire between two beats and a watching user blinks
  offline, silently.
- **New axis `PRESENCE_TTL_S`** (default 60s, against the 25s default
  heartbeat).

### Changed

- The README stopped claiming this package is unpublished. It has been on PyPI
  since 0.1.1 while the generated install line still said "from source".

### Notes for callers

`live` is liveness and nothing else: it says a socket is open, not that the
person is looking at it, and not that the caller is entitled to know. Who may
ask is the caller's deployment policy, as with the rest of the fleet's read
family. The answer names a stream *family*, never a stream, so it cannot leak
which conversation someone is in. And `last_seen` outlives the last session by
one TTL and no longer — a durable "last online" belongs to a profile row, not
to a liveness lease.

## [0.1.4] — 2026-09-02

### Fixed — realtime.E002 was blind to the deployment it guarded

Two blind spots, found on a live fleet whose every idle consumer died 4.9 s
into its wait while the check stayed green:

- **"Unset" stopped being a value.** redis-py 8.0 defaults `socket_timeout`
  to five seconds (`redis.asyncio.connection.DEFAULT_SOCKET_TIMEOUT`);
  channels-redis forwards no value of its own, so an unconfigured layer
  inherits whatever is installed — and the check blessed unset as the
  recommended answer. It now asks the installed library what unset means
  and fails E-level when that inherited default sits below the floor.
  The message says redis-py chose the number, because nothing in the
  deployment did.
- **The hosts-dict shape was invisible.** `{"hosts": [{"address": …,
  "socket_timeout": …}]}` is the form channels-redis actually forwards to
  `ConnectionPool.from_url` — the one an operator setting a per-host value
  writes — and the check read only `CONFIG` and `connection_kwargs`. All
  three shapes are read now; an explicit `socket_timeout: None` (the fix:
  blocking reads restored) is honoured in every one of them.

## [0.1.3] — 2026-09-02

### Fixed — the site registry drives the origin guard

A multibrand deployment (stapel-core 0.51's `stapel_core.sites`: one image, N
brand hosts) declares its hosts once, and everything host-shaped derives from
that declaration — `ALLOWED_HOSTS`, `CSRF_TRUSTED_ORIGINS`, core's own
WebSocket allowlist (`stapel_core.django.jwt.ws_origin` unions `STAPEL_SITES`
in). Everything except this package's `OriginGuard`, which read only
`STAPEL_REALTIME["ALLOWED_ORIGINS"]` — so a fleet whose chat socket listed the
first brand's origin served the second brand a 403 on every handshake, and the
product silently degraded to polling. The same deployment was guarded
differently per socket, which is the exact two-lists-that-can-disagree failure
the 0.44.1 core note warns about.

`OriginGuard` now unions the site registry's origins (every host and alias,
`https://`-schemed) into the configured allowlist, exactly as core does:

- The setting still answers "which *extra* origins may open a socket" (a Vite
  dev server, a native shell); the registry answers "which hosts do we serve".
  A deployment that declares both means both.
- Never a widening: an empty or broken registry contributes nothing (the
  breakage stays reported by `stapel_core.sites.E001`), a core older than the
  registry contributes nothing, and an explicit `allowed_origins=` argument
  remains a full override — the test seam stays deterministic.
- `realtime.W002` now stays silent when the registry supplies the allowlist:
  a fleet that declared its hosts has a live guard, and warning it otherwise
  trains operators to keep the second hand-list the registry exists to retire.
- New public helper `site_registry_origins()` for anyone assembling an
  allowlist by hand.

## [0.1.2] — 2026-08-24

### Fixed — the substrate pinned one minor of the core and froze everyone on it

`stapel-core>=0.33.2,<0.34` was a one-minor window, the standard discipline for
a library that depends on a moving sibling. It is the wrong discipline for a
**substrate**: this package is meant to be built on by every module that serves
a socket, so its ceiling becomes theirs. The first module to try hit it head-on
— stapel-chat 0.3.0 moved its own floor to core 0.41 to pick up the canonical
serializer seam, and `pip` could not resolve the pair at all:

```
stapel-chat 0.3.0 depends on stapel-core<1.0 and >=0.41.0
stapel-realtime 0.1.1 depends on stapel-core<0.34 and >=0.33.2
ERROR: ResolutionImpossible
```

The ceiling is now `<1.0`. Nothing else changed, and nothing in the code needed
to: the 193-test suite passes unmodified against core 0.43.

**Why dropping the cap is not a loosening.** A one-minor window is right where
the compatibility guarantee *is* the version number. Here it is not.
`tests/test_envelope.py` asserts, in both directions, that this package's frame
types and the core's `RESERVED_FRAME_TYPES` are equal sets — the very check
0.1.1 was released to add. That test fails the moment either half grows a type
the other does not know, which is precisely the break the pin was standing in
for, and it fails in CI against whatever core is actually installed rather than
against a number written months earlier. The range only ever had to name the
floor.

## [0.1.1] — 2026-08-22

The wire contract's two halves are now equal sets, not a pinned difference.

### Changed

- Floor raised to `stapel-core>=0.33.2,<0.34`. Core 0.33.2 added `replay_done`
  — and only it — to `RESERVED_FRAME_TYPES`, so the names this substrate emits
  and the names the core refuses to let a signal claim are the same eleven.
  This is a floor rather than a preference: on an older core a module can
  still name a signal `replay_done`, and a resuming client would read that
  courtesy frame as the end of its catch-up.
- `tests/test_envelope.py` asserts the difference is empty in **both**
  directions instead of pinning one known name. Either half growing a frame
  type the other does not know is a wire break, and that test is where it
  surfaces.

## [0.1.0] — 2026-08-22

First release: the delivery substrate for the **Signal** primitive
(`tasks/stapel-realtime-design.md` Ф1, `docs/pending/realtime-substrate.md` §1).
The fleet had three independently written browser sockets — chat, video and
studio-dialog — with three JWT paths, three close-code sets and two separate
implementations of the same resume protocol. This is the fourth, and the last:
chat's protocol generalized, with the gates the other two were missing.

### Added

- **Delivery seam** (`delivery.py`). `deliver(stream_key, frame)` implements
  the core 0.33 transport contract verbatim and registers itself as
  `"channels"` from `AppConfig.ready()`; a host opts in with
  `STAPEL_COMM["SIGNAL_TRANSPORT"] = "channels"` and the core's default stays
  `"none"`. Plus `deliver_frame()` for journal frames carrying a persisted
  `seq` and `revoke()` for ending a subscription now. All best-effort and
  non-raising: no Channels, no layer or a dead redis means the frame is
  dropped, which is the contract. The `transaction.on_commit` guarantee is the
  core's — this side is only asked to fan out and return.
- **`EphemeralStreamConsumer`** — at-most-once Signal fan-out. No `seq`, no
  history, read-only for the client.
- **`ResumableStreamConsumer`** — `hello{last_seq}` → `welcome` → replay →
  live, deduplicated by `seq`, bounded by `MAX_REPLAY` with an
  `error{code=resync}` verdict beyond it. Two module hooks
  (`get_server_seq`, `get_replay_rows`); everything else is the base class's.
- **Wire envelope v1** — `{v, type, stream, payload, seq?}`, published as
  `schemas/wire/envelope.v1.json` (the deliberate exception to "an L1 library
  ships no schemas"). It is half a contract whose other half the core wrote:
  `comm.signal()` builds this shape and the substrate forwards it verbatim, so
  a signal reaches the client under its own type. Frame kind is structural —
  `seq` present means journal, absent means ephemeral, with no mode flag to
  get wrong. The ten protocol type names are checked against the core's
  `RESERVED_FRAME_TYPES` by a test rather than agreed by comment. The `stream`
  field is populated but redundant under socket-per-stream: adding a field to
  a live envelope later would be breaking, reading one already there is not.
- **Stream keys** — parsing, and the Channels group name a key maps to. The
  canon itself belongs to the core (`comm.stream_key`) and is re-exported here
  rather than re-implemented: a second regex would be a second answer to "what
  is a legal key", and a module that only emits must be able to build one
  without this library. Long keys fold into a digest instead of truncating,
  because truncation would make two streams share one group.
- **Fail-closed `authorize()`** — a consumer that does not implement it
  subscribes nobody. Run on connect *and* on every `hello` (subscription and
  re-subscription), with the verdict cached for `AUTHORIZE_CACHE_S` so a
  reconnect does not pay a capability round-trip. `WorkspaceCapability` is the canonical implementation: one
  `require_capability` call, the same predicate and the same 30s cache HTTP
  uses, refusing on every non-answer including an unreachable peer.
- **Revoke → kick** — a `kick` frame and close 4410 the moment membership
  ends, instead of leaking until the client reconnects.
- **Heartbeat with token-expiry re-check** — each tick re-reads
  `stapel_claims["exp"]` and closes 4401 if it has passed. A socket that
  outlives its token is a session with a revoked credential; the substrate
  design did not cover this and the spec added it (§6.4).
- **Backpressure** — a bounded per-socket send queue; overflow closes 4413
  rather than buffering without bound or making the producer wait.
- **Close-code canon** (`close_codes.py`) — 4400/4401/4403/4404/4408/4410/
  4413/4503 with machine names, plus `TERMINAL_CLOSE_CODES`.
- **`build_websocket_application()`** — origin guard over core's G14 stack over
  a `URLRouter`, with `collect_websocket_urlpatterns()` discovering every
  installed app's `routing.websocket_urlpatterns`. The origin guard compares
  **with the port** — an allowlist entry of `studio.localhost` never matching
  `http://studio.localhost:8600` is the incident it exists for — and a
  configured-but-all-malformed allowlist refuses rather than falls open.
- **System checks** — `realtime.E001` (in-memory layer with >1 worker),
  `E002` (redis `socket_timeout` below the `BZPOPMIN` floor; redis-py 8
  defaults it to 5s), `E003` (an origin entry that can never match),
  `W001` (no layer), `W002` (guard off), `W003` (`HEARTBEAT_S = 0` disables
  liveness *and* the `exp` re-check), `W004` (a route outside `/ws/<mod>/…`).
- **`stapel_realtime.testing`** — `open_stream()` / `StreamClient`, an
  envelope-aware Channels client so a module testing its consumer does not wire
  the fourth `WebsocketCommunicator` by hand.
- **`e2e/`** — a two-worker ASGI host over a real redis, proving what a unit
  test cannot: on_commit delivery (and non-delivery on rollback), cross-worker
  fan-out in both directions, no cross-workspace leakage, and the bulk shape.
  It emits through the real `comm.signal()` seam, and the host imports nothing
  from this library — the split the design rests on, exercised rather than
  claimed. Measured on 2026-08-22: same-worker 6 ms, B→A 45 ms, one emit
  reaching both workers' sockets 5 ms, 100 signals in one transaction →
  100/100 frames on both sockets, 154 ms emit-to-last-frame, arrivals spread
  over well under 1 ms. The
  bulk shape is the answer to the refetch-storm risk: the burst arrives
  effectively instantaneously, so a debounce in the client's
  `useSignalInvalidate` is a requirement rather than a nicety — undebounced,
  those 100 signals are 100 REST refetches per connected browser.

### Notes

- Pinned to `stapel-core>=0.33,<0.34` — the minor that shipped the Signal
  primitive, published as 0.33.0/0.33.1. Older cores have no seam to register
  into, so the floor is not a preference.
- Known gap at the time of this release, reported upstream and closed in
  0.1.1: `replay_done` was emitted here and absent from the core's
  `RESERVED_FRAME_TYPES`.
- Migrating chat, video-lobby and studio-dialog onto these classes is Ф2/Ф3,
  deliberately not part of this release.
