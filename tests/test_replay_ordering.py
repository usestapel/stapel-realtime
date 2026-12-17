"""Gapless, ordered delivery per subscription, on every channel layer we ship.

The scenario these tests pin down: the socket is accepted (and so joined to
the stream's group) before the client's ``hello`` is dispatched. A journal
frame published in that window used to be pushed live *before* ``welcome``,
and its ``seq`` became the dedup cursor, so the replay that followed skipped
every older row the client never had.

Interleavings are forced with barriers on the consumer (an event set when a
group frame has been dispatched, hooks inside the journal reads), never with
sleeps. Each test runs on the in-memory layer, and on ``RedisChannelLayer`` —
the production transport — when ``REALTIME_TEST_REDIS`` names a server
(``redis://127.0.0.1:6379/0``); CI provides one.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import time

import pytest
from asgiref.sync import sync_to_async

from stapel_realtime import delivery
from stapel_realtime import envelope as wire
from stapel_realtime.close_codes import CLOSE_REVOKED
from stapel_realtime.consumers import JournalRow, ResumableStreamConsumer
from stapel_realtime.testing import open_stream

STREAM = "chat:conv:7"
CONV_KWARGS = {"conversation_id": "7"}
JOURNAL_TYPES = frozenset({wire.REPLAY, wire.LIVE})

REDIS_URL = os.environ.get("REALTIME_TEST_REDIS")
LAYERS = ["memory"] + (["redis"] if REDIS_URL else [])

JOURNAL: list[JournalRow] = []


async def _allow(scope, stream_key):
    return True


class GatedConsumer(ResumableStreamConsumer):
    """A journal consumer that reports each dispatched group frame.

    ``dispatched`` is set once the consumer has *handled* a ``realtime.frame``
    or ``realtime.revoke`` event, which is the only way to know the frame is
    past the channel layer without waiting a guessed amount of time.
    ``on_replay_read`` runs inside ``get_replay_rows``, between the
    ``welcome`` and the replay, to publish concurrently with the catch-up.
    """

    module = "chat"
    scope_type = "conv"
    stream_key_kwarg = "conversation_id"
    authorizer = staticmethod(_allow)

    dispatched: asyncio.Queue | None = None
    on_replay_read = None
    server_seq_override: int | None = None
    #: Replay reads that succeed before every further one raises.
    reads_before_failure: int | None = None
    #: One-shot: the next replay read sees rows up to this seq only, as a
    #: read from a lagging replica would.
    next_read_upto: int | None = None
    #: Every accepted consumer, newest last.
    instances: list = []

    async def connect(self):
        GatedConsumer.instances.append(self)
        await super().connect()

    async def get_server_seq(self) -> int:
        if self.server_seq_override is not None:
            return self.server_seq_override
        return JOURNAL[-1].seq if JOURNAL else 0

    async def get_replay_rows(self, after_seq, limit):
        budget = GatedConsumer.reads_before_failure
        if budget is not None:
            if budget <= 0:
                raise RuntimeError("journal unavailable")
            GatedConsumer.reads_before_failure = budget - 1
        snapshot = [row for row in JOURNAL if row.seq > after_seq]
        upto = GatedConsumer.next_read_upto
        if upto is not None:
            GatedConsumer.next_read_upto = None
            snapshot = [row for row in snapshot if row.seq <= upto]
        snapshot = snapshot[:limit]
        hook = GatedConsumer.on_replay_read
        if hook is not None:
            GatedConsumer.on_replay_read = None
            await hook()
        return snapshot

    async def realtime_frame(self, event):
        await super().realtime_frame(event)
        await self._report(("frame", event.get("seq")))

    async def realtime_revoke(self, event):
        await super().realtime_revoke(event)
        await self._report(("revoke", None))

    async def _report(self, item):
        if type(self).dispatched is not None:
            await type(self).dispatched.put(item)


@pytest.fixture(params=LAYERS)
def layer(request, settings):
    """Run the test on the named channel layer."""
    if request.param == "redis":
        settings.CHANNEL_LAYERS = {
            "default": {
                "BACKEND": "channels_redis.core.RedisChannelLayer",
                "CONFIG": {
                    # Blocking reads, as realtime.E002 asks of every host.
                    "hosts": [{"address": REDIS_URL, "socket_timeout": None}],
                    "prefix": "realtime-test",
                },
            }
        }
    yield request.param


@pytest.fixture(autouse=True)
def journal():
    JOURNAL.clear()
    GatedConsumer.dispatched = asyncio.Queue()
    GatedConsumer.on_replay_read = None
    GatedConsumer.server_seq_override = None
    GatedConsumer.reads_before_failure = None
    GatedConsumer.next_read_upto = None
    GatedConsumer.instances = []
    yield JOURNAL
    JOURNAL.clear()
    GatedConsumer.dispatched = None
    GatedConsumer.on_replay_read = None
    GatedConsumer.server_seq_override = None
    GatedConsumer.reads_before_failure = None
    GatedConsumer.next_read_upto = None
    GatedConsumer.instances = []


def row(seq: int) -> JournalRow:
    return JournalRow(seq=seq, payload={"body": f"m{seq}"})


async def publish(seq: int) -> None:
    """Store first, then fan out — the module's contract."""
    JOURNAL.append(row(seq))
    JOURNAL.sort(key=lambda r: r.seq)
    await sync_to_async(delivery.deliver_frame)(STREAM, {"body": f"m{seq}"}, seq=seq)


async def fan_out_only(seq: int) -> None:
    """The fan-out of a row already in the journal (a late or reordered one)."""
    await sync_to_async(delivery.deliver_frame)(STREAM, {"body": f"m{seq}"}, seq=seq)


async def dispatched(kind: str, seq=None, timeout: float = 5) -> None:
    """Barrier: wait until the consumer has handled that group event."""
    while True:
        item = await asyncio.wait_for(GatedConsumer.dispatched.get(), timeout)
        if item == (kind, seq):
            return


async def frames_until(socket, last_type: str, timeout: float = 5) -> list[wire.Frame]:
    frames = []
    while True:
        frame = await socket.receive(timeout=timeout)
        frames.append(frame)
        if frame.type == last_type:
            return frames


def journal_seqs(frames) -> list[int]:
    return [f.seq for f in frames if f.type in JOURNAL_TYPES]


def assert_welcome_first(frames) -> None:
    assert frames, "no frames"
    assert frames[0].type == wire.WELCOME, [(f.type, f.seq) for f in frames]


class TestLiveFrameBeforeHello:
    async def test_a_frame_published_while_subscribing_does_not_hide_an_older_one(
        self, user, layer
    ):
        """The reported sequence: seq 1 stored, socket joins, seq 2 fans out
        and is dispatched before the hello. Every seq arrives exactly once,
        in order, after ``welcome`` and before ``replay_done``."""
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(2)
        await dispatched("frame", 2)

        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)

        assert_welcome_first(frames)
        assert frames[0].payload["server_seq"] == 2
        assert journal_seqs(frames) == [1, 2]
        assert frames[-1].payload["up_to_seq"] == 2
        assert await socket.receive_nothing()
        await socket.close()

    async def test_a_reconnect_with_a_cursor_gets_the_whole_gap(self, user, layer):
        for n in (1, 2, 3, 4):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(5)
        await dispatched("frame", 5)

        await socket.send(wire.HELLO, {"last_seq": 2})
        frames = await frames_until(socket, wire.REPLAY_DONE)

        assert_welcome_first(frames)
        assert journal_seqs(frames) == [3, 4, 5]
        assert await socket.receive_nothing()
        await socket.close()

    async def test_a_frame_the_client_already_holds_is_not_sent_again(self, user, layer):
        for n in (1, 2, 3):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await fan_out_only(3)
        await dispatched("frame", 3)

        await socket.send(wire.HELLO, {"last_seq": 3})
        frames = await frames_until(socket, wire.REPLAY_DONE)

        assert_welcome_first(frames)
        assert journal_seqs(frames) == []
        assert await socket.receive_nothing()
        await socket.close()


class TestPublishDuringReplay:
    async def test_a_row_written_between_welcome_and_replay_arrives_once(
        self, user, layer
    ):
        JOURNAL.append(row(1))

        async def write_concurrently():
            await publish(2)

        GatedConsumer.on_replay_read = write_concurrently
        GatedConsumer.server_seq_override = 1
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        await dispatched("frame", 2)
        frames += await socket.drain()

        assert_welcome_first(frames)
        assert journal_seqs(frames) == [1, 2]
        await socket.close()


class TestLiveOrdering:
    async def test_fan_outs_arriving_out_of_order_are_delivered_in_order(
        self, user, layer
    ):
        """Two writers commit 2 then 3, but 3's fan-out wins the race."""
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        JOURNAL.extend([row(2), row(3)])
        await fan_out_only(3)
        await dispatched("frame", 3)
        await fan_out_only(2)
        await dispatched("frame", 2)

        frames = await socket.drain()
        assert [(f.type, f.seq) for f in frames] == [(wire.LIVE, 2), (wire.LIVE, 3)]
        await socket.close()

    async def test_holes_in_the_journal_are_not_waited_for(self, user, layer):
        """A journal may skip numbers (a row re-sequenced by an edit)."""
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        await publish(4)
        await dispatched("frame", 4)
        await publish(5)
        await dispatched("frame", 5)

        assert journal_seqs(await socket.drain()) == [4, 5]
        await socket.close()

    async def test_a_re_hello_replays_from_the_cursor_the_client_names(
        self, user, layer
    ):
        for n in (1, 2, 3):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=0)
        assert journal_seqs(await frames_until(socket, wire.REPLAY_DONE)) == [1, 2, 3]

        # The client dropped what it had after 1 (a reset view, a cleared
        # cache) and says so: its cursor is the truth, not ours.
        await socket.send(wire.HELLO, {"last_seq": 1})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        assert_welcome_first(frames)
        assert journal_seqs(frames) == [2, 3]
        await socket.close()


class TestKickWins:
    async def test_a_revoke_before_the_hello_sends_nothing_but_the_kick(
        self, user, layer
    ):
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(2)
        await dispatched("frame", 2)
        await sync_to_async(delivery.revoke)(STREAM, user.pk)
        await dispatched("revoke")
        await socket.send(wire.HELLO, {"last_seq": 0})

        assert (await socket.receive()).type == wire.KICK
        assert await socket.wait_closed() == CLOSE_REVOKED

    async def test_a_revoke_during_the_replay_is_the_last_frame(self, user, layer):
        JOURNAL.extend([row(1), row(2)])

        async def lose_access_mid_replay():
            await sync_to_async(delivery.revoke)(STREAM, user.pk)
            await publish(3)

        GatedConsumer.on_replay_read = lose_access_mid_replay
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.KICK)
        assert await socket.wait_closed() == CLOSE_REVOKED

        assert_welcome_first(frames)
        assert 3 not in journal_seqs(frames)


class TestWithoutHello:
    async def test_signals_flow_but_journal_frames_wait_for_the_hello(
        self, user, layer
    ):
        """A resumable socket has no cursor until ``hello``: a journal frame
        sent before it could only precede the ``welcome``."""
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(1)
        await dispatched("frame", 1)
        await sync_to_async(delivery.deliver)(
            STREAM, {"v": 1, "type": "room.updated", "stream": STREAM, "payload": {}}
        )
        assert (await socket.receive()).type == "room.updated"
        assert await socket.receive_nothing()

        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        assert_welcome_first(frames)
        assert journal_seqs(frames) == [1]
        await socket.close()

    async def test_a_burst_before_hello_is_served_from_the_journal(
        self, user, layer, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "MAX_REPLAY": 3}
        for n in (1, 2, 3):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        for n in (4, 5, 6, 7):
            await publish(n)
            await dispatched("frame", n)

        await socket.send(wire.HELLO, {"last_seq": 4})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        frames += await socket.drain()

        assert_welcome_first(frames)
        assert journal_seqs(frames) == [5, 6, 7]
        await socket.close()


class TestGapReadLimits:
    async def test_a_live_gap_wider_than_the_window_answers_resync(
        self, user, layer, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "MAX_REPLAY": 2}
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        JOURNAL.extend([row(2), row(3), row(4), row(5)])
        await fan_out_only(5)
        await dispatched("frame", 5)

        frames = await socket.drain()
        assert [(f.type, f.seq) for f in frames] == [(wire.RESYNC, None), (wire.LIVE, 5)]
        assert frames[0].payload == {"gap": 3, "window": 2, "server_seq": 4}
        await socket.close()

    async def test_a_failed_gap_read_closes_instead_of_skipping(self, user, layer):
        JOURNAL.append(row(1))
        GatedConsumer.reads_before_failure = 1
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        JOURNAL.extend([row(2), row(3)])
        await fan_out_only(3)

        assert await socket.wait_closed() == 1011


# ── bursts against the send queue ────────────────────────────────────────

#: The shipped defaults, named so a change to either is a visible decision.
DEFAULT_QUEUE = {"HEARTBEAT_S": 3600, "SEND_QUEUE_SIZE": 100, "MAX_REPLAY": 500}


class StalledWriter(GatedConsumer):
    """The wire stops taking frames while ``stall`` is clear."""

    stall: asyncio.Event | None = None

    async def send_json(self, content, close=False):
        if type(self).stall is not None:
            await type(self).stall.wait()
        await super().send_json(content, close=close)


async def receive_until_close(socket, timeout: float = 10):
    """Every frame, then the close code."""
    frames = []
    while True:
        out = await socket.communicator.receive_output(timeout=timeout)
        if out["type"] == "websocket.close":
            return frames, out.get("code")
        frames.append(wire.parse_frame(json.loads(out["text"])))


class TestBurstsAgainstTheSendQueue:
    @pytest.mark.parametrize("rows", [150, 500])
    async def test_a_resume_larger_than_the_send_queue_arrives_whole(
        self, user, layer, settings, rows
    ):
        settings.STAPEL_REALTIME = DEFAULT_QUEUE
        for n in range(1, rows + 1):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        assert_welcome_first(frames)
        assert journal_seqs(frames) == list(range(1, rows + 1))
        await socket.close()

    async def test_a_gap_read_larger_than_the_send_queue_arrives_whole(
        self, user, layer, settings
    ):
        settings.STAPEL_REALTIME = DEFAULT_QUEUE
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        JOURNAL.extend(row(n) for n in range(2, 152))
        await fan_out_only(152)
        frames = []
        while not frames or frames[-1].seq != 152:
            frames.append(await socket.receive(timeout=5))
        assert journal_seqs(frames) == list(range(2, 153))
        await socket.close()

    async def test_a_reader_that_takes_nothing_is_closed_4413(self, user, layer, settings):
        """The paced replay waits for the writer, but not for ever: one frame
        not taken within HEARTBEAT_TIMEOUT_S is the slow reader of 4413."""
        settings.STAPEL_REALTIME = {**DEFAULT_QUEUE, "HEARTBEAT_TIMEOUT_S": 1}
        for n in range(1, 151):
            JOURNAL.append(row(n))
        StalledWriter.stall = asyncio.Event()
        try:
            socket = await open_stream(StalledWriter, user=user, url_kwargs=CONV_KWARGS)
            started = time.monotonic()
            await socket.send(wire.HELLO, {"last_seq": 0})
            frames, code = await receive_until_close(socket)
            elapsed = time.monotonic() - started
        finally:
            StalledWriter.stall.set()
            StalledWriter.stall = None
        assert code == 4413
        assert elapsed < 3, f"closed after {elapsed:.1f}s, HEARTBEAT_TIMEOUT_S is 1"
        assert frames == []
        assert GatedConsumer.instances[-1]._closing

    async def test_a_close_during_a_paced_send_stops_the_replay(
        self, user, layer, settings
    ):
        """A concurrent close (heartbeat, token expiry, re-authorization)
        ends the wait at once, and nothing reaches the wire after it."""
        settings.STAPEL_REALTIME = DEFAULT_QUEUE
        for n in range(1, 151):
            JOURNAL.append(row(n))
        StalledWriter.stall = asyncio.Event()
        try:
            socket = await open_stream(StalledWriter, user=user, url_kwargs=CONV_KWARGS)
            consumer = GatedConsumer.instances[-1]
            await socket.send(wire.HELLO, {"last_seq": 0})
            while consumer._outbox.qsize() < 100:
                await asyncio.sleep(0)
            await consumer.close(code=4408)
            StalledWriter.stall.set()
            frames, code = await receive_until_close(socket)
        finally:
            StalledWriter.stall = None
        assert code == 4408
        assert frames == []


class TestCursorAheadOfTheJournal:
    async def test_hello_ahead_of_the_server_answers_resync(self, user, layer):
        """A truncated or restored journal, or another stream's cursor."""
        for n in (1, 2, 3):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 10})
        welcome = await socket.receive()
        resync = await socket.receive()
        assert welcome.type == wire.WELCOME
        assert resync.type == wire.RESYNC
        assert resync.payload == {"gap": -7, "window": 500, "server_seq": 3}

        for n in range(4, 12):
            await publish(n)
            await dispatched("frame", n)
        assert journal_seqs(await socket.drain()) == list(range(4, 12))
        await socket.close()


class TestFramesBeforeHello:
    async def test_a_replay_read_that_missed_a_frame_is_followed_by_a_journal_read(
        self, user, layer
    ):
        """Store-first puts every pre-hello frame at or below server_seq; a
        read that does not see it yet (a lagging replica) must not lose it."""
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(2)
        await dispatched("frame", 2)
        GatedConsumer.server_seq_override = 1
        GatedConsumer.next_read_upto = 1

        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        frames += await socket.drain()
        assert_welcome_first(frames)
        assert journal_seqs(frames) == [1, 2]
        await socket.close()


# ── interleavings from review ────────────────────────────────────────────


async def collect(socket, timeout=0.5):
    out = []
    while True:
        more = await socket.drain(timeout=timeout)
        if not more:
            return out
        out += more


def assert_gapless(frames, expected):
    seqs = journal_seqs(frames)
    assert seqs == sorted(seqs), seqs
    assert len(seqs) == len(set(seqs)), seqs
    assert set(seqs) == set(expected), (sorted(set(expected) - set(seqs)), seqs)


class TestInterleavings:
    @pytest.mark.parametrize("seed", range(4))
    async def test_shuffled_writers_around_subscribe_and_replay(self, user, layer, seed):
        """Fan-outs shuffled and split: before hello, inside the replay read,
        after replay_done. Stored first, as the precondition requires."""
        rnd = random.Random(seed)
        for n in range(1, 16):
            JOURNAL.append(row(n))
        order = list(range(6, 31))
        rnd.shuffle(order)
        before = [s for s in order if s <= 15][:5]
        rest = [s for s in order if s not in before]

        async def during():
            for s in range(16, 22):
                JOURNAL.append(row(s))
            await asyncio.gather(*(fan_out_only(s) for s in rest if s <= 21))

        GatedConsumer.on_replay_read = during
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await asyncio.gather(*(fan_out_only(s) for s in before))
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        assert_welcome_first(frames)
        for s in range(22, 31):
            JOURNAL.append(row(s))
        await asyncio.gather(*(fan_out_only(s) for s in rest if s > 21))
        frames += await collect(socket)
        assert_gapless(frames, range(1, 31))
        await socket.close()

    async def test_a_re_hello_while_a_replay_runs(self, user, layer):
        for n in range(1, 6):
            JOURNAL.append(row(n))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)

        async def during():
            await publish(6)

        GatedConsumer.on_replay_read = during
        await socket.send(wire.HELLO, {"last_seq": 0})
        await socket.send(wire.HELLO, {"last_seq": 2})
        frames = await frames_until(socket, wire.REPLAY_DONE)
        await publish(7)
        frames += await collect(socket)
        welcomes = [i for i, f in enumerate(frames) if f.type == wire.WELCOME]
        assert len(welcomes) == 2 and welcomes[0] == 0
        first, second = frames[: welcomes[1]], frames[welcomes[1]:]
        # Live 6 may go out between the two hellos; the second one replays
        # from the cursor the client named, whatever was sent before.
        assert journal_seqs(first) in ([1, 2, 3, 4, 5], [1, 2, 3, 4, 5, 6])
        assert journal_seqs(second) == [3, 4, 5, 6, 7]
        await socket.close()

    async def test_a_close_during_a_gap_read_sends_nothing_more(self, user, layer):
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)
        consumer = GatedConsumer.instances[-1]

        async def closing():
            consumer._closing = True  # what the re-authorization task does

        JOURNAL.extend([row(2), row(3)])
        GatedConsumer.on_replay_read = closing
        await fan_out_only(3)
        await dispatched("frame", 3)
        assert await socket.receive_nothing()

    async def test_a_revoke_queued_behind_a_gap_read_is_the_last_frame(
        self, user, layer
    ):
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)

        async def revoke_now():
            await sync_to_async(delivery.revoke)(STREAM, user.pk)
            JOURNAL.append(row(4))
            await fan_out_only(4)

        JOURNAL.extend([row(2), row(3)])
        GatedConsumer.on_replay_read = revoke_now
        await fan_out_only(3)
        frames = await frames_until(socket, wire.KICK)
        assert [(f.type, f.seq) for f in frames] == [
            (wire.LIVE, 2),
            (wire.LIVE, 3),
            (wire.KICK, None),
        ]
        assert await socket.wait_closed() == CLOSE_REVOKED

    async def test_two_sockets_of_one_user_each_get_everything(self, user, layer):
        a = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        b = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await publish(1)
        await a.send(wire.HELLO, {"last_seq": 0})
        await publish(2)
        await b.send(wire.HELLO, {"last_seq": 0})
        await asyncio.gather(*(publish(n) for n in range(3, 10)))
        fa, fb = await collect(a), await collect(b)
        assert_gapless(fa, range(1, 10))
        assert_gapless(fb, range(1, 10))
        await a.close()
        await b.close()

    async def test_a_lost_tail_frame_waits_for_the_next_frame(self, user, layer):
        """The stated limit: no periodic catch-up. A stored row whose fan-out
        is lost arrives with the next frame (or a reconnect), not by itself."""
        JOURNAL.append(row(1))
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.hello(last_seq=1)
        await socket.expect(wire.REPLAY_DONE)
        JOURNAL.append(row(2))
        assert await socket.receive_nothing(timeout=0.5)
        await publish(3)
        assert journal_seqs(await collect(socket)) == [2, 3]
        await socket.close()


# ── a slow but healthy wire ──────────────────────────────────────────────


class SlowWire(GatedConsumer):
    """Each frame takes ``delay`` seconds to leave: a slow, moving reader."""

    delay: float = 0.0

    async def send_json(self, content, close=False):
        await asyncio.sleep(type(self).delay)
        await super().send_json(content, close=close)


async def read_answering_pings(socket, stop, timeout: float = 10):
    """Frames until ``stop(frame)``, answering every ping as a client does;
    raises if the socket closes first."""
    frames = []
    while True:
        out = await socket.communicator.receive_output(timeout=timeout)
        assert out["type"] != "websocket.close", (out, [(f.type, f.seq) for f in frames])
        frame = wire.parse_frame(json.loads(out["text"]))
        if frame.type == wire.PING:
            await socket.send(wire.PONG)
            continue
        frames.append(frame)
        if stop(frame):
            return frames


class TestSlowHealthyWire:
    async def test_a_live_frame_right_after_a_long_replay_waits_its_turn(
        self, user, layer, settings
    ):
        """The replay ends with the queue full; the live frame behind it is
        paced like the replay, not overflowed into a 4413."""
        settings.STAPEL_REALTIME = DEFAULT_QUEUE
        for n in range(1, 151):
            JOURNAL.append(row(n))

        async def live_at_once():
            await publish(151)

        GatedConsumer.on_replay_read = live_at_once
        SlowWire.delay = 0.003
        socket = await open_stream(SlowWire, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await read_answering_pings(
            socket, lambda f: f.type == wire.LIVE and f.seq == 151
        )
        assert_welcome_first(frames)
        assert wire.REPLAY_DONE in [f.type for f in frames]
        assert journal_seqs(frames) == list(range(1, 152))
        await socket.close()

    async def test_heartbeats_on_a_slow_link_do_not_kill_a_long_replay(
        self, user, layer, settings
    ):
        """Pings while the replay holds the dispatcher: the client answers,
        the answers wait behind the replay, and nothing closes 4408/4413."""
        settings.STAPEL_REALTIME = {**DEFAULT_QUEUE, "HEARTBEAT_S": 1, "HEARTBEAT_TIMEOUT_S": 1}
        for n in range(1, 301):
            JOURNAL.append(row(n))
        SlowWire.delay = 0.01  # 300 rows: about three seconds on the wire
        socket = await open_stream(SlowWire, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await read_answering_pings(socket, lambda f: f.type == wire.REPLAY_DONE)
        assert journal_seqs(frames) == list(range(1, 301))

        await publish(301)
        frames = await read_answering_pings(socket, lambda f: f.seq == 301)
        assert journal_seqs(frames) == [301]
        await socket.close()

    async def test_a_revoke_during_a_slow_replay_discards_the_rest_and_kicks(
        self, user, layer, settings
    ):
        """What the user gets: the replay frames already on the wire, then
        the kick next, then 4410. Queued, unsent rows are discarded."""
        settings.STAPEL_REALTIME = DEFAULT_QUEUE
        for n in range(1, 151):
            JOURNAL.append(row(n))

        async def revoke_now():
            await sync_to_async(delivery.revoke)(STREAM, user.pk)

        GatedConsumer.on_replay_read = revoke_now
        SlowWire.delay = 0.02
        socket = await open_stream(SlowWire, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames, code = await receive_until_close(socket)

        assert code == CLOSE_REVOKED
        assert frames[-1].type == wire.KICK
        seqs = journal_seqs(frames)
        assert seqs == list(range(1, len(seqs) + 1))
        assert len(seqs) < 150

    async def test_a_slow_journal_read_holding_the_dispatcher_is_not_a_dead_client(
        self, user, layer, settings
    ):
        """A ping goes out while the replay read is still running; the pong
        cannot be handled until the read returns. That is not a 4408."""
        settings.STAPEL_REALTIME = {**DEFAULT_QUEUE, "HEARTBEAT_S": 1, "HEARTBEAT_TIMEOUT_S": 1}
        JOURNAL.extend([row(1), row(2)])

        async def slow_read():
            await asyncio.sleep(3.5)  # the journal query, not a synchronization

        GatedConsumer.on_replay_read = slow_read
        socket = await open_stream(GatedConsumer, user=user, url_kwargs=CONV_KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 0})
        frames = await read_answering_pings(socket, lambda f: f.type == wire.REPLAY_DONE)
        assert journal_seqs(frames) == [1, 2]
        await publish(3)
        frames = await read_answering_pings(socket, lambda f: f.seq == 3)
        await socket.close()
