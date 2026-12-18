"""Ping cadence on an idle socket, on every channel layer we ship.

The shipped clients count ANY frame as proof of life and give up after
``HEARTBEAT_S + HEARTBEAT_TIMEOUT_S`` of silence. On an idle socket the ping is
the only frame there is, so the server must ping every ``HEARTBEAT_S``, from
ping to ping, however promptly the client answers; the pong deadline runs on
its own clock.

Timing is real and scaled down through settings: a 0.4 s beat and the 1 s
floor of ``HEARTBEAT_TIMEOUT_S`` keep the two clocks far enough apart that a
loop which waits out the pong window before its next sleep (1.4 s from ping to
ping) cannot pass for one that does not (0.4 s). Runs on the in-memory layer,
and on ``RedisChannelLayer`` when ``REALTIME_TEST_REDIS`` names a server.
"""
from __future__ import annotations

import asyncio
import json
import os
import time

import pytest

from stapel_realtime import checks
from stapel_realtime import envelope as wire
from stapel_realtime.close_codes import CLOSE_HEARTBEAT_TIMEOUT
from stapel_realtime.consumers import (
    EphemeralStreamConsumer,
    JournalRow,
    ResumableStreamConsumer,
)
from stapel_realtime.testing import open_stream

REDIS_URL = os.environ.get("REALTIME_TEST_REDIS")
LAYERS = ["memory"] + (["redis"] if REDIS_URL else [])

BEAT = 0.4
GRACE = 1.0  # the floor HEARTBEAT_TIMEOUT_S is clamped to
SCALED = {"HEARTBEAT_S": BEAT, "HEARTBEAT_TIMEOUT_S": GRACE, "AUTHORIZE_CACHE_S": 300}
#: Scheduling slack on a loaded CI runner.
SLACK = 0.25

KWARGS = {"workspace_id": "42"}


async def _allow(scope, stream_key):
    return True


class IdleEphemeral(EphemeralStreamConsumer):
    module = "recordings"
    scope_type = "ws"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(_allow)


class IdleJournal(ResumableStreamConsumer):
    module = "chat"
    scope_type = "conv"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(_allow)

    async def get_server_seq(self) -> int:
        return 1

    async def get_replay_rows(self, after_seq, limit):
        return [JournalRow(seq=1, payload={"body": "m1"})][:limit] if after_seq < 1 else []


CONSUMERS = {"ephemeral": IdleEphemeral, "resumable": IdleJournal}


@pytest.fixture(params=LAYERS)
def layer(request, settings):
    if request.param == "redis":
        settings.CHANNEL_LAYERS = {
            "default": {
                "BACKEND": "channels_redis.core.RedisChannelLayer",
                "CONFIG": {
                    "hosts": [{"address": REDIS_URL, "socket_timeout": None}],
                    "prefix": "realtime-heartbeat-test",
                },
            }
        }
    yield request.param


@pytest.fixture(autouse=True)
async def warm_layer(request):
    """One round trip through the layer before the clock starts, so the
    first connection to the broker is not measured as a heartbeat."""
    if "layer" not in request.fixturenames:
        yield
        return
    request.getfixturevalue("layer")
    from channels.layers import get_channel_layer

    channel_layer = get_channel_layer()
    channel = await channel_layer.new_channel()
    await channel_layer.group_add("heartbeat-warmup", channel)
    await channel_layer.group_discard("heartbeat-warmup", channel)
    yield


class Watch:
    """Everything one socket received in a window, timed on arrival."""

    def __init__(self):
        self.frames: list[tuple[float, wire.Frame]] = []
        self.close_code: int | None = None
        self.closed_at: float | None = None

    @property
    def pings(self) -> list[float]:
        return [at for at, frame in self.frames if frame.type == wire.PING]

    def gaps(self, times) -> list[float]:
        return [b - a for a, b in zip(times, times[1:])]


async def watch(socket, seconds: float, *, answer=lambda n: 0.0) -> Watch:
    """Read every frame for ``seconds`` (or until the close), answering pings.

    ``answer(n)`` is the delay before the pong to the n-th ping (0-based), or
    ``None`` to leave it unanswered. Reads the communicator's queue directly:
    its ``receive_output`` cancels the application on a timeout.
    """
    seen = Watch()
    communicator = socket.communicator
    started = time.monotonic()
    pending: list[asyncio.Task] = []

    async def pong_after(delay):
        await asyncio.sleep(delay)
        await socket.send(wire.PONG)

    try:
        while True:
            left = started + seconds - time.monotonic()
            if left <= 0:
                return seen
            try:
                message = await asyncio.wait_for(communicator.output_queue.get(), left)
            except asyncio.TimeoutError:
                return seen
            now = time.monotonic()
            if message["type"] == "websocket.close":
                seen.close_code = message.get("code")
                seen.closed_at = now
                return seen
            frame = wire.parse_frame(json.loads(message["text"]))
            seen.frames.append((now, frame))
            if frame.type == wire.PING:
                delay = answer(len(seen.pings) - 1)
                if delay == 0:
                    await socket.send(wire.PONG)
                elif delay is not None:
                    pending.append(asyncio.create_task(pong_after(delay)))
    finally:
        for task in pending:
            task.cancel()


@pytest.mark.parametrize("kind", sorted(CONSUMERS))
class TestIdleCadence:
    async def test_pings_are_heartbeat_s_apart_when_pongs_are_prompt(
        self, kind, user, layer, settings
    ):
        """Four periods of an idle socket: no close, one ping per HEARTBEAT_S."""
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(CONSUMERS[kind], user=user, url_kwargs=KWARGS)
        accepted = time.monotonic()
        await socket.send(wire.HELLO, {"last_seq": 1})
        seen = await watch(socket, 4 * BEAT + BEAT / 2)
        await socket.close()

        assert seen.close_code is None, f"closed {seen.close_code} on an idle socket"
        pings = seen.pings
        gaps = seen.gaps(pings)
        assert len(pings) >= 4, f"{len(pings)} pings in four periods: {gaps}"
        assert pings[0] - accepted < BEAT + SLACK
        # A late tick shortens the next gap on a fixed schedule, so a single
        # gap has no lower bound; the schedule as a whole does.
        average = (pings[-1] - pings[0]) / (len(pings) - 1)
        assert abs(average - BEAT) < SLACK, f"average gap {average:.3f}s: {gaps}"
        for gap in gaps:
            assert gap < BEAT + SLACK, (
                f"ping-to-ping {gap:.3f}s, HEARTBEAT_S is {BEAT}: {gaps}"
            )

    async def test_an_idle_client_never_hears_silence_for_its_liveness_window(
        self, kind, user, layer, settings
    ):
        """The client's view: the longest silence on the wire stays well
        inside HEARTBEAT_S + HEARTBEAT_TIMEOUT_S, the window both shipped
        clients give up after."""
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(CONSUMERS[kind], user=user, url_kwargs=KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 1})
        seen = await watch(socket, 3 * (BEAT + GRACE))
        await socket.close()

        assert seen.close_code is None
        silences = seen.gaps([at for at, _ in seen.frames])
        assert max(silences) < BEAT + SLACK, (
            f"longest silence {max(silences):.3f}s; a client window of "
            f"{BEAT + GRACE}s would have closed at it: {silences}"
        )


class TestPresenceBesideThePing:
    @pytest.mark.parametrize("failure", ["sleeps", "raises"])
    async def test_a_slow_or_failing_presence_write_never_moves_a_ping(
        self, failure, user, settings, monkeypatch
    ):
        from stapel_realtime import presence

        def broken(*args, **kwargs):
            if failure == "sleeps":
                time.sleep(3 * BEAT)
            raise RuntimeError("cache down")

        monkeypatch.setattr(presence, "record_heartbeat", broken)
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 1})
        seen = await watch(socket, 4 * BEAT + BEAT / 2)
        await socket.close()

        assert seen.close_code is None
        pings = seen.pings
        assert len(pings) >= 4, f"{len(pings)} pings: {seen.gaps(pings)}"
        average = (pings[-1] - pings[0]) / (len(pings) - 1)
        assert abs(average - BEAT) < SLACK, seen.gaps(pings)


class TestFirstTickIsSpread:
    async def test_the_first_ping_falls_in_the_second_half_of_the_period(
        self, user, settings, monkeypatch
    ):
        from stapel_realtime import consumers

        asked = []

        def lowest(low, high):
            asked.append((low, high))
            return low

        monkeypatch.setattr(consumers.random, "uniform", lowest)
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        accepted = time.monotonic()
        await socket.send(wire.HELLO, {"last_seq": 1})
        seen = await watch(socket, 3 * BEAT)
        await socket.close()

        assert asked == [(0.5, 1.0)]
        pings = seen.pings
        assert pings[0] - accepted < BEAT * 0.5 + SLACK / 2
        assert abs(pings[1] - pings[0] - BEAT) < SLACK

    async def test_the_dead_peer_bound_holds_from_connect(self, user, settings):
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        connected = time.monotonic()
        await socket.send(wire.HELLO, {"last_seq": 1})
        seen = await watch(socket, 3 * (BEAT + GRACE), answer=lambda n: None)
        assert seen.close_code == 4408
        assert seen.closed_at - connected < BEAT + GRACE + SLACK


class TestPongDeadline:
    async def test_a_client_that_stops_answering_closes_4408_in_time(
        self, user, layer, settings
    ):
        """Answers two pings, then goes quiet: 4408 within HEARTBEAT_S +
        HEARTBEAT_TIMEOUT_S of the last pong."""
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        seen = await watch(
            socket, 3 * (BEAT + GRACE), answer=lambda n: 0.0 if n < 2 else None
        )

        assert seen.close_code == CLOSE_HEARTBEAT_TIMEOUT
        last_answered = seen.pings[1]
        assert seen.closed_at - last_answered < BEAT + GRACE + SLACK, (
            f"closed {seen.closed_at - last_answered:.3f}s after the last pong"
        )
        first_unanswered = seen.pings[2]
        assert GRACE - SLACK < seen.closed_at - first_unanswered < GRACE + SLACK

    async def test_one_ping_at_a_time_while_the_pong_is_due(self, user, layer, settings):
        """A client that never answers gets one ping, not one per beat, and
        the deadline it misses is HEARTBEAT_TIMEOUT_S from that ping."""
        settings.STAPEL_REALTIME = SCALED
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        seen = await watch(socket, 3 * (BEAT + GRACE), answer=lambda n: None)

        assert seen.close_code == CLOSE_HEARTBEAT_TIMEOUT
        assert len(seen.pings) == 1, seen.pings
        assert GRACE - SLACK < seen.closed_at - seen.pings[0] < GRACE + SLACK

    async def test_a_late_pong_inside_the_grace_keeps_the_socket(
        self, user, layer, settings
    ):
        """Pongs that take longer than a beat but less than the grace: the
        socket stays open, and the next ping waits for the answer instead of
        piling up behind it."""
        settings.STAPEL_REALTIME = SCALED
        late = BEAT * 1.5
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        seen = await watch(socket, 3 * (BEAT + GRACE), answer=lambda n: late)
        await socket.close()

        assert seen.close_code is None, f"closed {seen.close_code}"
        gaps = seen.gaps(seen.pings)
        assert len(seen.pings) >= 3, gaps
        for gap in gaps:
            # The beat after the answer: the next tick that finds no ping due.
            assert late < gap < 2 * BEAT + SLACK, gaps


class TestWelcomeAdvertisesTheHeartbeat:
    @pytest.mark.parametrize("kind", sorted(CONSUMERS))
    async def test_welcome_carries_the_server_heartbeat(self, kind, user, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 25, "HEARTBEAT_TIMEOUT_S": 10}
        socket = await open_stream(CONSUMERS[kind], user=user, url_kwargs=KWARGS)
        welcome = await socket.hello(last_seq=1)
        await socket.close()
        assert welcome.payload["heartbeat_s"] == 25
        assert welcome.payload["heartbeat_timeout_s"] == 10

    async def test_the_advertised_grace_is_the_one_enforced(self, user, settings):
        """HEARTBEAT_TIMEOUT_S is clamped to one second; the welcome says so."""
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 0.05, "HEARTBEAT_TIMEOUT_S": 0.2}
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        welcome = await socket.hello()
        await socket.close()
        assert welcome.payload["heartbeat_s"] == 0.05
        assert welcome.payload["heartbeat_timeout_s"] == 1.0

    async def test_no_heartbeat_is_advertised_as_zero(self, user, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 0}
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        welcome = await socket.hello()
        await socket.close()
        assert welcome.payload["heartbeat_s"] == 0

    async def test_the_welcome_validates_against_the_wire_schema(self, user, settings):
        jsonschema = pytest.importorskip("jsonschema")
        from pathlib import Path

        schema_path = Path(__file__).resolve().parent.parent / "schemas" / "wire" / "envelope.v1.json"
        schema = json.loads(schema_path.read_text())
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 25}
        socket = await open_stream(IdleJournal, user=user, url_kwargs=KWARGS)
        await socket.send(wire.HELLO, {"last_seq": 1})
        raw = await socket.communicator.receive_json_from()
        await socket.close()
        jsonschema.validate(raw, schema)
        jsonschema.validate(raw["payload"], {**schema["$defs"]["welcome"], "$defs": schema["$defs"]})


class TestHeartbeatValues:
    @pytest.mark.parametrize(
        "value", [float("inf"), float("nan"), -1, True, "25", None, 10**9]
    )
    @pytest.mark.parametrize("key", ["HEARTBEAT_S", "HEARTBEAT_TIMEOUT_S"])
    async def test_welcome_is_valid_json_whatever_the_setting(
        self, key, value, user, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 25, "HEARTBEAT_TIMEOUT_S": 10, key: value}
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        await socket.send(wire.HELLO, {})
        raw = await socket.communicator.receive_from()
        await socket.close()
        assert "Infinity" not in raw and "NaN" not in raw
        payload = json.loads(raw, parse_constant=lambda c: pytest.fail(c))["payload"]
        for field in ("heartbeat_s", "heartbeat_timeout_s"):
            number = payload[field]
            assert type(number) in (int, float) and 0 <= number <= 3600

    async def test_a_value_above_the_maximum_is_clamped(self, user, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 10**9, "HEARTBEAT_TIMEOUT_S": 10**9}
        socket = await open_stream(IdleEphemeral, user=user, url_kwargs=KWARGS)
        welcome = await socket.hello()
        await socket.close()
        assert welcome.payload["heartbeat_s"] == 3600
        assert welcome.payload["heartbeat_timeout_s"] == 3600


class TestHeartbeatValuesCheck:
    @pytest.mark.parametrize(
        "value", [float("inf"), float("nan"), -0.5, True, False, "25", None, [1]]
    )
    @pytest.mark.parametrize("key", ["HEARTBEAT_S", "HEARTBEAT_TIMEOUT_S"])
    def test_a_value_that_is_not_a_period_is_an_error(self, key, value, settings):
        settings.STAPEL_REALTIME = {key: value}
        problems = checks.check_heartbeat_values(None)
        assert [p.id for p in problems] == ["realtime.E004"]
        assert key in problems[0].msg

    @pytest.mark.parametrize("value", [0, 0.05, 25, 25.5, 3600, 10**9])
    def test_a_finite_number_is_fine(self, value, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": value, "HEARTBEAT_TIMEOUT_S": value}
        assert checks.check_heartbeat_values(None) == []

    def test_the_check_is_registered(self):
        assert checks.check_heartbeat_values in checks.ALL_CHECKS


class TestClientWindowCheck:
    def test_the_default_beat_fits_the_shipped_client_window(self, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 25}
        assert checks.check_client_liveness_window(None) == []

    def test_a_beat_the_shipped_clients_would_outwait_warns(self, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 30}
        problems = checks.check_client_liveness_window(None)
        assert [p.id for p in problems] == ["realtime.W008"]
        assert "35" in problems[0].msg

    def test_no_heartbeat_is_left_to_w003(self, settings):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 0}
        assert checks.check_client_liveness_window(None) == []

    def test_the_check_is_registered(self):
        assert checks.check_client_liveness_window in checks.ALL_CHECKS
