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
import os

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

    async def get_server_seq(self) -> int:
        if self.server_seq_override is not None:
            return self.server_seq_override
        return JOURNAL[-1].seq if JOURNAL else 0

    async def get_replay_rows(self, after_seq, limit):
        budget = type(self).reads_before_failure
        if budget is not None:
            if budget <= 0:
                raise RuntimeError("journal unavailable")
            type(self).reads_before_failure = budget - 1
        snapshot = [row for row in JOURNAL if row.seq > after_seq][:limit]
        hook = type(self).on_replay_read
        if hook is not None:
            type(self).on_replay_read = None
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
                "CONFIG": {"hosts": [REDIS_URL], "prefix": "realtime-test"},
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
    yield JOURNAL
    JOURNAL.clear()
    GatedConsumer.dispatched = None
    GatedConsumer.on_replay_read = None
    GatedConsumer.server_seq_override = None
    GatedConsumer.reads_before_failure = None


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

    async def test_a_full_holding_area_loses_nothing(self, user, layer, settings):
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
