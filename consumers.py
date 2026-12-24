"""The two consumers every browser socket in the fleet is built from.

Before this module the fleet had three independent implementations of the same
socket — chat, video and studio-dialog each with their own auth, their own
close codes, their own resume protocol. Two of them (chat, dialog) solved the
*same* problem twice. This is the fourth implementation, and it is the last
one: everything below is a generalization of chat's protocol, which is the one
that was actually proven by tests in production shape.

* :class:`EphemeralStreamConsumer` — Signal delivery. Frames carry no ``seq``
  and are never persisted; a client that was not connected gets nothing and
  refetches over REST. This is the degenerate case of the resumable protocol,
  not a different animal.
* :class:`ResumableStreamConsumer` — a journal with catch-up:
  ``hello{last_seq}`` -> ``welcome`` -> replay -> live, deduplicated by
  ``seq``, with a bounded replay window. The module supplies two hooks (the
  current sequence, and the rows after a sequence) and nothing else.

Both inherit the same substrate: G14 authentication, the fail-closed
:mod:`~stapel_realtime.authorize` seam re-asked every ``AUTHORIZE_CACHE_S``
on an open socket, the v1 envelope, heartbeat with token-expiry re-check,
disconnect-on-overflow backpressure, and revoke-to-kick.

Channels is an optional extra. Importing this module without it raises a clear
ImportError; nothing in the package imports it at app-ready time, so an
HTTP-only host pays nothing.
"""
from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Sequence

try:
    from channels.generic.websocket import AsyncJsonWebsocketConsumer
except ImportError as exc:  # pragma: no cover - exercised via optional-dep test
    raise ImportError(
        "stapel_realtime.consumers requires the optional 'channels' dependency. "
        "Install it with:\n    pip install 'stapel-realtime[channels]'"
    ) from exc

from asgiref.sync import sync_to_async

from . import envelope as wire
from . import presence
from .authorize import deny
from .close_codes import (
    CLOSE_FORBIDDEN,
    CLOSE_HEARTBEAT_TIMEOUT,
    CLOSE_OVERFLOW,
    CLOSE_PROTOCOL_ERROR,
    CLOSE_REVOKED,
    CLOSE_STREAM_UNKNOWN,
    CLOSE_UNAUTHENTICATED,
)
from .conf import heartbeat_s, heartbeat_timeout_s, realtime_settings
from .delivery import GROUP_TYPE_FRAME, GROUP_TYPE_REVOKE, GROUP_TYPE_SIGNAL
from .streams import InvalidStreamKey, build_stream_key, group_name, parse_stream_key

logger = logging.getLogger(__name__)

#: Malformed frames tolerated before the socket is closed 4400. One is a
#: client bug worth reporting; a stream of them is a client that will not stop.
_PROTOCOL_STRIKES = 3

#: Subprotocol values core's handshake reads as "the token follows".
_AUTH_SUBPROTOCOLS = frozenset(
    {"authorization", "bearer", "access_token", "jwt", "token"}
)


def _seconds(value: float) -> int | float:
    """A finite duration for the wire: ``25``, not ``25.0``."""
    if not math.isfinite(value):
        raise ValueError(f"not a finite duration: {value!r}")
    return int(value) if float(value).is_integer() else value


@dataclass(frozen=True)
class JournalRow:
    """One replayable row: its persisted sequence and the frame payload."""

    seq: int
    payload: dict[str, Any]


class BaseStreamConsumer(AsyncJsonWebsocketConsumer):
    """Shared substrate. Not used directly — pick one of the two subclasses.

    Declarative wiring: set ``module``, ``scope_type`` and
    ``stream_key_kwarg`` and the canonical stream key is derived from the URL
    route, or override :meth:`get_stream_key` for anything else::

        class RecordingsConsumer(EphemeralStreamConsumer):
            module = "recordings"
            scope_type = "ws"
            stream_key_kwarg = "workspace_id"
            authorizer = WorkspaceCapability("recordings.read")
    """

    #: Segments of the canonical stream key (see :mod:`stapel_realtime.streams`).
    module: str | None = None
    scope_type: str | None = None
    topic: str | None = None
    #: URL kwarg carrying the scope id.
    stream_key_kwarg: str | None = None

    #: ``async (scope, stream_key) -> bool``. ``None`` means :func:`deny`.
    authorizer: Callable[[dict, str], Awaitable[bool]] | None = None

    #: Client frame types that act on the stream (writes). Each one re-asks
    #: :meth:`authorize` uncached before its handler runs, so a right withdrawn
    #: by any path — including one that never calls ``revoke()`` — stops the
    #: next write, not the next reconnect. Read-only consumers leave it empty.
    reauthorize_frames: frozenset[str] = frozenset()

    # ── lifecycle ────────────────────────────────────────────────────────

    async def connect(self):
        self.stream_key: str | None = None
        self.group: str | None = None
        self._presence_session: str | None = None
        self._max_seq_sent = 0
        self._protocol_strikes = 0
        self._pong_pending = False
        self._closing = False
        self._writer_task: asyncio.Task | None = None
        self._heartbeat_task: asyncio.Task | None = None
        self._pong_task: asyncio.Task | None = None
        self._presence_task: asyncio.Task | None = None
        self._reauthorize_task: asyncio.Task | None = None
        self._wire_progress_at = time.monotonic()
        self._wire_closed = False
        self._final_sent = False
        self._ping_taken = asyncio.Event()
        self._outbox: asyncio.Queue = asyncio.Queue(
            maxsize=max(1, int(realtime_settings.SEND_QUEUE_SIZE))
        )

        # 1. Authentication. G14 normally rejects before we are reached; this
        #    is the belt for a host that mounted the router without it.
        user = self.scope.get("user")
        if user is None or not getattr(user, "is_authenticated", False):
            await self.close(code=CLOSE_UNAUTHENTICATED)
            return
        if self._token_expired():
            await self.close(code=CLOSE_UNAUTHENTICATED)
            return

        # 2. Which stream is this socket?
        try:
            self.stream_key = await self.get_stream_key()
        except (InvalidStreamKey, KeyError, ValueError) as exc:
            logger.warning("realtime: cannot resolve a stream key: %s", exc)
            await self.close(code=CLOSE_STREAM_UNKNOWN)
            return

        # 3. Authorization — fail-closed, before accept, before group_add.
        if not await self._authorize_cached(force=True):
            await self.close(code=CLOSE_FORBIDDEN)
            return

        self.group = group_name(self.stream_key)
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()
        # 4. Presence, only now: a socket refused above never happened, and
        #    counting it would make the fleet's liveness oracle answer yes for
        #    a person who was just told no.
        self._presence_session = self.channel_name
        await self._presence_write(
            presence.record_connect,
            self._user_id(),
            self._presence_session,
            family=self.presence_family(),
        )
        self._writer_task = asyncio.create_task(self._writer_loop())
        interval = heartbeat_s()
        if interval > 0:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(interval))
        recheck = self._reauthorize_interval()
        if recheck > 0:
            self._reauthorize_task = asyncio.create_task(
                self._reauthorize_loop(recheck)
            )

    async def accept(self, subprotocol=None, *args, **kwargs):
        """Without an explicit ``subprotocol``, answer with the auth scheme."""
        if subprotocol is None:
            subprotocol = self._auth_subprotocol()
        await super().accept(subprotocol, *args, **kwargs)

    def _auth_subprotocol(self) -> str | None:
        """The offered auth scheme name to answer the handshake with.

        A client that offers subprotocols fails the connection unless the
        answer names one of them. Only a bare scheme name is ever selected:
        every other value in an auth offer may hold the token.
        """
        for offered in self.scope.get("subprotocols") or ():
            if offered.lower() in _AUTH_SUBPROTOCOLS:
                return offered
        return None

    async def disconnect(self, code):
        self._closing = True
        for task in (
            self._heartbeat_task,
            self._writer_task,
            self._reauthorize_task,
            getattr(self, "_pong_task", None),
            getattr(self, "_presence_task", None),
            getattr(self, "_stall_task", None),
        ):
            if task is not None:
                task.cancel()
        session = getattr(self, "_presence_session", None)
        if session:
            # Only a session this socket actually counted is uncounted here.
            # Decrementing one it never added would strand the user offline
            # while a real tab of theirs is open.
            self._presence_session = None
            await self._presence_write(
                presence.record_disconnect, self._user_id(), session
            )
        if getattr(self, "group", None):
            await self.channel_layer.group_discard(self.group, self.channel_name)

    async def get_stream_key(self) -> str:
        """The canonical stream key this socket serves.

        The declarative default builds it from ``module``/``scope_type``/
        ``stream_key_kwarg``; override for a key the URL does not spell out.
        """
        if not (self.module and self.scope_type and self.stream_key_kwarg):
            raise NotImplementedError(
                f"{type(self).__name__} must set module/scope_type/"
                "stream_key_kwarg or override get_stream_key()"
            )
        kwargs = (self.scope.get("url_route") or {}).get("kwargs") or {}
        scope_id = kwargs[self.stream_key_kwarg]
        return build_stream_key(self.module, self.scope_type, str(scope_id), self.topic)

    async def authorize(self, scope: dict, stream_key: str) -> bool:
        """May this connection watch this stream? Default: no."""
        authorizer = self.authorizer
        if authorizer is None:
            return await deny(scope, stream_key)
        return await authorizer(scope, stream_key)

    async def _authorize_cached(self, *, force: bool = False) -> bool:
        """``authorize()`` on connect, on every ``hello``, on every frame in
        :attr:`reauthorize_frames` (uncached) and on the periodic re-check.

        The substrate requires the check on subscription *and* re-subscription
        — a socket that was authorized once and then re-hellos must not be
        taken on trust. Re-asking on every hello without a cache would put a
        capability round-trip on the reconnect path, so a verdict is reused
        for ``AUTHORIZE_CACHE_S`` seconds, the same window the HTTP capability
        cache already accepts. Shortening a specific stream's window is what
        :func:`~stapel_realtime.delivery.revoke` is for.
        """
        now = time.monotonic()
        if not force and now < getattr(self, "_authorized_until", 0.0):
            return True
        allowed = await self.authorize(self.scope, self.stream_key)
        if allowed:
            ttl = float(realtime_settings.AUTHORIZE_CACHE_S or 0)
            self._authorized_until = now + max(0.0, ttl)
        else:
            self._authorized_until = 0.0
        return allowed

    # ── inbound ──────────────────────────────────────────────────────────

    async def receive(self, text_data=None, bytes_data=None, **kwargs):
        """Every inbound frame first meets the token's ``exp``.

        Checked here, below ``receive_json``, so a subclass that overrides
        ``receive_json`` (and does work before calling ``super()``) never acts
        on a frame from an expired credential.
        """
        if self._token_expired():
            if not self._closing:
                await self._close_expired()
            return
        await super().receive(text_data=text_data, bytes_data=bytes_data, **kwargs)

    async def receive_json(self, content, **kwargs):
        try:
            frame = wire.parse_frame(content)
        except wire.InvalidEnvelope as exc:
            self._protocol_strikes += 1
            await self._error(wire.ERROR_BAD_ENVELOPE, str(exc))
            if self._protocol_strikes >= _PROTOCOL_STRIKES:
                # Drain first: the client deserves to read why it was dropped.
                await self._drain_then_close(CLOSE_PROTOCOL_ERROR)
            return
        handler = self.frame_handlers().get(frame.type)
        if handler is None:
            await self._error(
                wire.ERROR_BAD_TYPE, f"unknown or unaccepted frame type {frame.type!r}"
            )
            return
        if frame.type == wire.HELLO or frame.type in self.reauthorize_frames:
            allowed = await self._authorize_cached(
                force=frame.type in self.reauthorize_frames
            )
            if not allowed:
                await self._lost_access()
                return
        await handler(frame)

    async def _lost_access(self) -> None:
        """Say why, then close 4403 — terminal: the same credentials will not
        get back in until the user's rights change."""
        await self._final_frame(
            wire.error_frame(
                wire.ERROR_UNAUTHORIZED,
                "no longer authorized for this stream",
                stream=self.stream_key,
            )
        )
        await self._drain_then_close(CLOSE_FORBIDDEN)

    def frame_handlers(self) -> dict[str, Callable[[wire.Frame], Awaitable[None]]]:
        """client frame type -> handler. Subclasses extend this mapping."""
        return {
            wire.HELLO: self.on_hello,
            wire.PING: self.on_ping,
            wire.PONG: self.on_pong,
        }

    async def on_hello(self, frame: wire.Frame) -> None:
        """Ephemeral default: acknowledge, nothing to replay."""
        await self.send_frame(wire.WELCOME, self.welcome_payload(server_seq=0))

    def welcome_payload(self, **fields: Any) -> dict[str, Any]:
        """``fields`` plus the heartbeat terms this socket is held to.

        ``heartbeat_s`` is the ping period (0: the server sends no pings) and
        ``heartbeat_timeout_s`` the grace for a ``pong``, as enforced. A
        client sizes its own silence window from them instead of from a
        compiled-in default, so a deployment that changes ``HEARTBEAT_S``
        does not have its clients reconnect on an idle socket.
        """
        return {
            **fields,
            "heartbeat_s": _seconds(heartbeat_s()),
            "heartbeat_timeout_s": _seconds(self._stall_limit()),
        }

    async def on_ping(self, frame: wire.Frame) -> None:
        await self.send_frame(wire.PONG)

    async def on_pong(self, frame: wire.Frame) -> None:
        self._pong_pending = False
        answered = self.__dict__.get("_pong_answered")
        if answered is not None:
            answered.set()

    # ── group events (server -> socket) ──────────────────────────────────

    async def realtime_signal(self, event):
        """``realtime.signal`` — a Signal envelope, forwarded verbatim.

        The core built this frame and the client reads it as the core wrote
        it: the signal's own type in ``type``, no ``seq``, nothing added on
        the way. Re-wrapping would put a second envelope shape between two
        packages that already agreed on one.
        """
        frame = dict(event.get("frame") or {})
        if not frame:
            return
        frame.setdefault("stream", self.stream_key)
        await self._enqueue(frame)

    async def realtime_frame(self, event):
        """``realtime.frame`` — a journal frame, deduplicated by ``seq``."""
        await self.send_frame(
            wire.LIVE, event.get("payload") or {}, seq=event.get("seq")
        )

    async def realtime_revoke(self, event):
        """``realtime.revoke`` — rights withdrawn; say so, then close 4410."""
        target = event.get("user_id")
        if target is not None and str(target) != str(self._user_id()):
            return
        await self._final_frame(
            wire.frame(
                wire.KICK,
                {"reason": event.get("reason") or "access_revoked"},
                stream=self.stream_key,
            )
        )
        await self._drain_then_close(CLOSE_REVOKED)

    # ── outbound ─────────────────────────────────────────────────────────

    @property
    def _closing(self) -> bool:
        event = self.__dict__.get("_closing_event")
        return event is not None and event.is_set()

    @_closing.setter
    def _closing(self, value: bool) -> None:
        event = self.__dict__.get("_closing_event")
        if event is None:
            event = self.__dict__["_closing_event"] = asyncio.Event()
        if value:
            event.set()
        else:
            event.clear()

    async def close(self, *args, **kwargs):
        """Every close path stops the producers and the writer."""
        self._closing = True
        self._wire_closed = True
        await super().close(*args, **kwargs)

    async def dispatch(self, message):
        """Track whether a handler holds the dispatcher (see the heartbeat)."""
        idle = self._idle_event()
        self.__dict__["_busy"] = self.__dict__.get("_busy", 0) + 1
        idle.clear()
        try:
            await super().dispatch(message)
        finally:
            self.__dict__["_busy"] -= 1
            if not self.__dict__["_busy"]:
                idle.set()

    def _idle_event(self) -> asyncio.Event:
        event = self.__dict__.get("_idle")
        if event is None:
            event = self.__dict__["_idle"] = asyncio.Event()
            event.set()
        return event

    async def send_frame(
        self, frame_type: str, payload: dict[str, Any] | None = None, *, seq=None
    ) -> bool:
        """Queue one envelope, waiting for room. Deduplicates journal frames by ``seq``.

        Every protocol frame is paced: the caller waits for the writer rather
        than overflowing the queue, so a burst of any size up to
        ``MAX_REPLAY`` and the live traffic after it reach a slow but moving
        reader whole. The wait ends the moment the socket starts closing.
        False when it is closing.
        """
        if seq is not None:
            seq = int(seq)
            if seq <= self._max_seq_sent:
                return True  # already sent — the replay/live overlap after a resume
            self._max_seq_sent = seq
        envelope = wire.frame(frame_type, payload, seq=seq, stream=self.stream_key)
        return await self._enqueue_paced(envelope)

    async def _error(self, code: str, message: str) -> None:
        await self._enqueue(wire.error_frame(code, message, stream=self.stream_key))

    async def _enqueue(self, envelope: dict) -> None:
        """Lossy and non-blocking: signals and protocol errors.

        A signal is at-most-once by contract and the truth is behind REST, so
        one that finds the queue full is dropped rather than making a flood
        stall the consumer or closing a reader that is still taking frames.
        A reader that has stopped is closed by the stall watch (4413).
        """
        if self._closing:
            return
        try:
            self._outbox.put_nowait(envelope)
        except asyncio.QueueFull:
            self._watch_stall()
            logger.debug(
                "realtime: %s send queue full; dropped a %s frame",
                self.stream_key,
                envelope.get("type"),
            )

    async def _enqueue_paced(self, envelope: dict) -> bool:
        if self._closing:
            return False
        try:
            self._outbox.put_nowait(envelope)
            return True
        except asyncio.QueueFull:
            pass
        self._watch_stall()
        put = asyncio.ensure_future(self._outbox.put(envelope))
        stop = asyncio.ensure_future(self.__dict__["_closing_event"].wait())
        try:
            await asyncio.wait({put, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()
            if not put.done():
                put.cancel()
        return put.done() and not put.cancelled() and not self._closing

    async def _final_frame(self, envelope: dict) -> None:
        """Make ``envelope`` the next and the last frame on the wire.

        Producers stop first; frames queued but not yet taken are discarded
        (a reader that lost access gets nothing more of the stream), and the
        writer drops anything a producer still slips in behind it.
        """
        if getattr(self, "_wire_closed", False):
            return
        self._closing = True
        while True:
            try:
                self._outbox.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._outbox.task_done()
        self._final_envelope = envelope
        self._outbox.put_nowait(envelope)

    def _stall_limit(self) -> float:
        return max(1.0, heartbeat_timeout_s())

    def _watch_stall(self) -> None:
        task = getattr(self, "_stall_task", None)
        if task is None or task.done():
            self._stall_task = asyncio.create_task(self._stall_watch())

    async def _stall_watch(self) -> None:
        """The one slow-reader rule: frames are waiting and the writer has
        taken none for ``HEARTBEAT_TIMEOUT_S`` -> close 4413."""
        limit = self._stall_limit()
        since = time.monotonic()
        while not self._closing:
            await asyncio.sleep(max(0.0, since + limit - time.monotonic()))
            if self._closing or self._outbox.empty():
                return
            progress = self._wire_progress_at
            if progress <= since:
                logger.info(
                    "realtime: %s took no frame for %.0fs; closing 4413",
                    self.stream_key,
                    limit,
                )
                await self.close(code=CLOSE_OVERFLOW)
                return
            since = progress

    async def _writer_loop(self):
        while True:
            envelope = await self._outbox.get()
            self._wire_progress_at = time.monotonic()
            if envelope is getattr(self, "_ping_envelope", None):
                self._ping_taken.set()
            if getattr(self, "_wire_closed", False) or self._final_sent:
                # Nothing goes on the wire after the close frame or the
                # final kick/error.
                self._outbox.task_done()
                continue
            try:
                # self.send_json, not super()'s: a subclass that decorates the
                # wire (metrics, a test that stalls it) must see every frame.
                # Nothing in this package calls send_json directly, so there
                # is no path back into the queue.
                await self.send_json(envelope)
            except Exception:  # pragma: no cover - socket died under us
                logger.debug("realtime: send failed", exc_info=True)
                self._outbox.task_done()
                return
            if envelope is getattr(self, "_final_envelope", None):
                self._final_sent = True
            self._outbox.task_done()

    async def _drain_then_close(self, code: int) -> None:
        """Let the queued frames reach the wire, then close with ``code``.

        Bounded: a reader that is not draining must not keep the socket (and
        the revoke that is trying to end it) alive.
        """
        self._closing = True
        try:
            await asyncio.wait_for(self._outbox.join(), timeout=1.0)
        except Exception:  # pragma: no cover - slow reader (TimeoutError included)
            pass
        await self.close(code=code)

    # ── heartbeat + token expiry ─────────────────────────────────────────

    async def _heartbeat_loop(self, interval: float):
        """One tick every ``interval`` seconds, measured from tick to tick.

        A tick re-checks the token's ``exp``, sends a ``ping`` unless the
        previous one is still unanswered (one at a time) and renews the
        presence lease. The first tick comes after a random share
        (one half to all) of ``interval``, so sockets that reconnect together
        do not ping in step; every later tick is one ``interval`` after the
        one before. The pong deadline runs on its own task, so neither the
        client's answer nor the wait for it moves the next tick: an idle
        client hears a frame every ``HEARTBEAT_S``, the period ``welcome``
        advertises. A ping waits for room in the queue like every protocol
        frame; a tick that overran is not repaid with a burst.
        """
        timeout = self._stall_limit()
        due = time.monotonic() + interval * random.uniform(0.5, 1.0)
        while True:
            await asyncio.sleep(max(0.0, due - time.monotonic()))
            due += interval
            if self._closing:
                return
            if self._token_expired():
                await self._close_expired()
                return
            if not self._pong_pending:
                if not await self._send_ping(timeout):
                    return
            # The same tick renews the presence lease: one timer for "this
            # socket is alive" and "this person is watching". The write runs
            # beside the loop, after the ping, so a slow or failing cache can
            # neither delay nor skip the next ping.
            self._renew_presence()
            now = time.monotonic()
            if due <= now:
                due = now + interval

    def _renew_presence(self) -> None:
        """Start this tick's lease renewal unless the last one is still running."""
        if not self._presence_session:
            return
        task = self._presence_task
        if task is not None and not task.done():
            return
        self._presence_task = asyncio.create_task(
            self._presence_write(
                presence.record_heartbeat,
                self._user_id(),
                self._presence_session,
                family=self.presence_family(),
            )
        )

    async def _send_ping(self, timeout: float) -> bool:
        """Queue one ``ping`` and start its pong deadline. False when closing."""
        self._pong_pending = True
        self._ping_taken.clear()
        answered = self.__dict__["_pong_answered"] = asyncio.Event()
        ping = wire.frame(wire.PING, None, stream=self.stream_key)
        self._ping_envelope = ping
        if not await self._enqueue_paced(ping):
            return False
        self._pong_task = asyncio.create_task(self._pong_deadline(answered, timeout))
        return True

    async def _until(self, event: asyncio.Event) -> bool:
        """Wait for ``event``; False if the socket starts closing first."""
        done = asyncio.ensure_future(event.wait())
        stop = asyncio.ensure_future(self.__dict__["_closing_event"].wait())
        try:
            await asyncio.wait({done, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            done.cancel()
            stop.cancel()
        return not self._closing

    async def _pong_deadline(self, answered: asyncio.Event, timeout: float) -> None:
        """Close 4408 unless this ping is answered within ``timeout``.

        The deadline runs from the moment the ping left the queue, so a slow
        wire does not count against the client. A pong is handled only
        between two handlers, so while one holds the dispatcher (a long
        replay) the answer may be waiting behind it: the deadline restarts
        once the dispatcher is free. A reader that is dead meanwhile stops
        taking frames, and the stall watch closes it 4413.
        """
        if not await self._until(self._ping_taken):
            return
        while True:
            try:
                await asyncio.wait_for(self._until(answered), timeout)
                return
            except asyncio.TimeoutError:
                pass
            if self._closing or answered.is_set():
                return
            if self.__dict__.get("_busy"):
                if not await self._until(self._idle_event()):
                    return
                continue
            logger.info(
                "realtime: %s answered no ping for %.0fs; closing 4408",
                self.stream_key,
                timeout,
            )
            self._closing = True
            await self.close(code=CLOSE_HEARTBEAT_TIMEOUT)
            return

    # ── periodic re-authorization ────────────────────────────────────────

    def _reauthorize_interval(self) -> float:
        """Seconds between two re-asks of :meth:`authorize` on an open socket.

        ``AUTHORIZE_CACHE_S`` is the promised ceiling on how long a withdrawn
        right keeps a live stream; with the cache off (0) the heartbeat sets
        the pace instead. Both 0: no periodic re-check (``revoke()`` only).
        """
        cache = float(realtime_settings.AUTHORIZE_CACHE_S or 0)
        if cache > 0:
            return cache
        return heartbeat_s()

    async def _reauthorize_loop(self, interval: float):
        """Re-run ``authorize()`` every ``interval`` seconds, uncached.

        Without this the verdict given at connect lasted for the life of the
        socket: a subscriber who never re-sent ``hello`` kept receiving after
        losing access unless the module remembered to ``revoke()`` on every
        path that withdraws it. A failing authorizer closes 1011 — not
        terminal, so the client reconnects and is asked again at the door;
        keeping the stream open on an unanswered question would fail open.
        """
        while True:
            await asyncio.sleep(interval)
            if self._closing:
                return
            try:
                allowed = await self._authorize_cached(force=True)
            except Exception:
                logger.warning(
                    "realtime: re-authorization failed on %s; closing 1011",
                    self.stream_key,
                    exc_info=True,
                )
                self._closing = True
                await self.close(code=1011)
                return
            if self._closing:
                return
            if not allowed:
                logger.info(
                    "realtime: access withdrawn on %s; closing 4403", self.stream_key
                )
                await self._lost_access()
                return

    def _token_expired(self) -> bool:
        """Has the token this socket was admitted with expired?

        Same rule as the handshake's verifier (no leeway; expired when
        ``exp <= now``), so a socket never outlives what the door would admit.

        A scope with no ``stapel_claims`` at all was not admitted by a token
        (the host authenticated it some other way): there is nothing to
        expire. A scope WITH claims but no usable ``exp`` fails closed: core's
        JWT middleware has stamped ``exp`` on every admitted token since
        stapel-core 0.100.0, so claims without it come from something that
        cannot say when the credential ends, and "never" is not an answer a
        socket may act on. Only a finite number is an ``exp``: NaN and
        infinity never compare as passed, and a string is not what a verifier
        stamps.
        """
        if "stapel_claims" not in self.scope:
            return False
        claims = self.scope.get("stapel_claims")
        exp = claims.get("exp") if isinstance(claims, dict) else None
        if isinstance(exp, bool) or not isinstance(exp, (int, float)):
            return True
        if isinstance(exp, float) and not math.isfinite(exp):
            return True
        return exp <= time.time()

    async def _close_expired(self) -> None:
        """Close 4401: a socket that outlives its token is a session with a
        revoked credential (spec §6.4). Not terminal — the client reconnects
        with a fresh token, transparently in cookie mode."""
        logger.info("realtime: token expired on %s; closing 4401", self.stream_key)
        self._closing = True
        await self.close(code=CLOSE_UNAUTHENTICATED)

    # ── presence ─────────────────────────────────────────────────────────

    def presence_family(self) -> str | None:
        """Stream family this socket counts towards in the presence registry.

        The module segment of the stream key — ``chat``, ``video``, ``calls``
        — read from the key the socket actually serves rather than from the
        class attribute, so a consumer that overrides
        :meth:`get_stream_key` is still counted under the family it really
        joined. ``None`` when the key does not parse; presence then answers
        only the unscoped "watching anything at all" question, which is the
        one a push suppressor asks.
        """
        try:
            return parse_stream_key(self.stream_key).module
        except (InvalidStreamKey, TypeError):
            return self.module

    async def _presence_write(self, action, *args, **kwargs) -> None:
        """Run one presence write off the loop. Never raises, never closes.

        A cache round trip is blocking work and belongs in a thread, and a
        registry that cannot be written is a degraded oracle, not a broken
        socket: the fleet falls back to the unconditional behaviour presence
        exists to improve on.
        """
        try:
            await sync_to_async(action, thread_sensitive=False)(*args, **kwargs)
        except Exception:  # presence never closes a socket
            logger.warning(
                "realtime: presence write failed on %s", self.stream_key, exc_info=True
            )

    def _user_id(self):
        user = self.scope.get("user")
        return getattr(user, "pk", None) or getattr(user, "id", None)


class EphemeralStreamConsumer(BaseStreamConsumer):
    """Signal delivery: at-most-once fan-out, no history, no ``seq``.

    A frame this socket misses is gone, and that is the contract — the truth
    is in the database behind REST and the client refetches. The consumer is
    read-only for the client: writes go through REST/Function, never through
    the socket (spec §10, "not building now").
    """

    async def on_hello(self, frame: wire.Frame) -> None:
        await self.send_frame(wire.WELCOME, self.welcome_payload(ephemeral=True))


class ResumableStreamConsumer(BaseStreamConsumer):
    """A journal with catch-up, generalized from ``stapel_chat.ChatConsumer``.

    Two hooks, both async, both called with the socket's ``stream_key``
    already resolved:

    * :meth:`get_server_seq` — the highest sequence the module has persisted.
    * :meth:`get_replay_rows` — rows with ``seq > after_seq``, ascending,
      at most ``limit`` of them.

    Everything else — the welcome, the bounded replay, the resync verdict, the
    dedup between replay and live — is here, once.

    Store-first is a rule for the *module*, not something this class can
    enforce: write the row, then fan out
    :func:`~stapel_realtime.delivery.deliver_frame` on commit. Then a dropped
    socket costs nothing, because the journal, not the transport, is the
    durable thing.

    Delivery invariant, per subscription: ``welcome`` precedes every journal
    frame; every row the journal holds in ``(last_seq, server_seq]`` is sent
    before ``replay_done``; after it, journal frames go out exactly once and
    in ascending ``seq``. The cursor (``_max_seq_sent``) only ever names a
    point up to which the journal has been read for this client, so it is
    safe to drop anything at or below it:

    * a live frame dispatched before ``hello`` (the socket joins its group at
      accept) is not sent: under store-first its row is already in the
      journal the replay reads. Only its ``seq`` is remembered, so a replay
      served by a read that did not see it yet is followed by a journal read
      up to that ``seq``;
    * a live frame that skips past ``cursor + 1`` first reads the skipped
      range from the journal, so a fan-out that overtook an older one, or
      the older one lost on the bus, never becomes a silent gap.

    Precondition (the module's): a row is visible to ``get_replay_rows``
    before any higher ``seq`` is fanned out, i.e. ``seq`` allocation is
    serialized with the commit (a row lock held to the commit, as chat's
    ``Conversation.last_seq`` is). Otherwise a gap read can run before the
    lower row commits, and that row is lost to this subscription.

    Every journal frame is paced (the producer waits for the writer); a
    reader that stops taking frames is closed 4413 by the stall watch.
    """

    async def connect(self):
        self._subscribed = False
        self._held_max_seq = 0
        await super().connect()

    async def get_server_seq(self) -> int:
        raise NotImplementedError(
            f"{type(self).__name__} must implement get_server_seq()"
        )

    async def get_replay_rows(self, after_seq: int, limit: int) -> Sequence[JournalRow]:
        raise NotImplementedError(
            f"{type(self).__name__} must implement get_replay_rows()"
        )

    async def on_hello(self, frame: wire.Frame) -> None:
        last_seq = frame.payload.get("last_seq") or 0
        try:
            last_seq = max(0, int(last_seq))
        except (TypeError, ValueError):
            await self._error(wire.ERROR_BAD_ENVELOPE, "'last_seq' must be an integer")
            return
        if self._closing:
            return

        server_seq = int(await self.get_server_seq())
        if self._closing:
            return
        # The client's word is the cursor, also on a re-hello: what this
        # socket sent earlier is not what the client says it holds.
        self._max_seq_sent = last_seq
        if not await self.send_frame(
            wire.WELCOME, self.welcome_payload(server_seq=server_seq)
        ):
            return

        limit = int(realtime_settings.MAX_REPLAY)
        if last_seq > server_seq or server_seq - last_seq > limit:
            # Ahead of the journal (restored or truncated, another stream's
            # cursor) or wider than the window: nothing is replayed and the
            # client re-hydrates over HTTP. A frame of its own rather than an
            # `error`: a normal instruction, and the socket stays open.
            # `gap` is negative when the client is ahead.
            if not await self.send_frame(
                wire.RESYNC,
                {
                    "gap": server_seq - last_seq,
                    "window": limit,
                    "server_seq": server_seq,
                },
            ):
                return
            self._max_seq_sent = server_seq
        else:
            rows = await self.get_replay_rows(last_seq, limit)
            if self._closing:
                return
            for row in rows:
                if not await self.send_frame(
                    wire.REPLAY, row.payload, seq=row.seq
                ):
                    return
            if not await self.send_frame(
                wire.REPLAY_DONE, {"up_to_seq": server_seq}
            ):
                return
            # Rows <= server_seq the replay did not return do not exist for
            # this subscriber.
            self._max_seq_sent = max(self._max_seq_sent, server_seq)
        self._subscribed = True

        held, self._held_max_seq = self._held_max_seq, 0
        if held > self._max_seq_sent:
            # A frame fanned out before the hello that the replay did not
            # cover (a lagging read): fetch it from the journal now.
            await self._fill_gap(self._max_seq_sent, held + 1)

    async def realtime_frame(self, event):
        """``realtime.frame`` — dropped before ``hello``, then gap-checked."""
        seq = event.get("seq")
        if seq is None:
            await super().realtime_frame(event)
            return
        seq = int(seq)
        if not self._subscribed:
            self._held_max_seq = max(self._held_max_seq, seq)
            return
        await self._send_live(seq, event.get("payload") or {})

    async def _send_live(self, seq: int, payload: dict[str, Any]) -> None:
        if self._closing or seq <= self._max_seq_sent:
            return
        cursor = self._max_seq_sent
        if seq > cursor + 1 and not await self._fill_gap(cursor, seq):
            return
        await self.send_frame(wire.LIVE, payload, seq=seq)

    async def _fill_gap(self, cursor: int, seq: int) -> bool:
        """Send the journal rows in ``(cursor, seq)``; the cursor ends at ``seq - 1``.

        False when the socket must not carry on: it is closing, or the journal
        could not be read (closed 1011, so the client resumes from its own
        cursor instead of skipping the gap).
        """
        limit = int(realtime_settings.MAX_REPLAY)
        missing = seq - cursor - 1
        if missing > limit:
            if not await self.send_frame(
                wire.RESYNC,
                {"gap": missing, "window": limit, "server_seq": seq - 1},
            ):
                return False
            self._max_seq_sent = seq - 1
            return True
        try:
            rows = await self.get_replay_rows(cursor, missing)
        except Exception:
            logger.warning(
                "realtime: gap read failed on %s; closing 1011",
                self.stream_key,
                exc_info=True,
            )
            self._closing = True
            await self.close(code=1011)
            return False
        if self._closing:
            return False
        for row in rows:
            if row.seq < seq and not await self.send_frame(
                wire.LIVE, row.payload, seq=row.seq
            ):
                return False
        self._max_seq_sent = max(self._max_seq_sent, seq - 1)
        return True


__all__ = [
    "BaseStreamConsumer",
    "EphemeralStreamConsumer",
    "ResumableStreamConsumer",
    "JournalRow",
    "GROUP_TYPE_FRAME",
    "GROUP_TYPE_REVOKE",
    "GROUP_TYPE_SIGNAL",
]
