"""An accepted socket ends when the token it was admitted with expires.

Nothing here injects claims. The token is minted by core's token API, the
handshake goes through ``build_websocket_application`` — core's real JWT
middleware in front of the router — and the consumer reads whatever that
middleware put in ``scope["stapel_claims"]``. A test that hands the consumer a
hand-written ``{"exp": ...}`` proves the comparison, not that the claim ever
arrives; the expiry check passed such tests for months while the real
middleware delivered claims without ``exp`` and no socket was ever closed.

The consumer's wall clock is moved with ``monkeypatch`` (it reads
``time.time``); the handshake's clock is PyJWT's and is never faked, so the
reconnect test waits for a one-second token to really expire.
"""
import asyncio
import json
import time

import pytest
from asgiref.sync import sync_to_async
from channels.testing.websocket import WebsocketCommunicator
from django.urls import path

from stapel_realtime import consumers as consumers_module
from stapel_realtime import envelope as wire
from stapel_realtime.asgi import build_websocket_application
from stapel_realtime.close_codes import CLOSE_UNAUTHENTICATED
from stapel_realtime.consumers import EphemeralStreamConsumer
from stapel_realtime.testing import StreamClient

pytestmark = pytest.mark.django_db(transaction=True)


async def _allow(scope, stream_key):
    return True


class Watched(EphemeralStreamConsumer):
    module = "recordings"
    scope_type = "ws"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(_allow)


PATTERNS = [path("ws/watch/<workspace_id>", Watched.as_asgi())]
#: The heartbeat waits at least one second for a pong, so one tick is
#: HEARTBEAT_S + 1 s; two ticks fit comfortably in this.
TICKS = 2.5


@pytest.fixture
def provider(settings):
    from stapel_core.django.jwt.provider import jwt_provider

    settings.JWT_ACCESS_TOKEN_LIFETIME = 3600
    jwt_provider.reset()
    yield jwt_provider
    jwt_provider.reset()


@pytest.fixture
def beating(settings):
    settings.STAPEL_REALTIME = {"HEARTBEAT_S": 0.05, "HEARTBEAT_TIMEOUT_S": 1}


@pytest.fixture
def clock(monkeypatch):
    """The consumer's wall clock; ``clock.at(t)`` pins it to ``t``."""
    real = time.time

    class Clock:
        pinned = None

        def at(self, t):
            self.pinned = float(t)

    c = Clock()
    monkeypatch.setattr(
        consumers_module.time, "time", lambda: real() if c.pinned is None else c.pinned
    )
    return c


async def _mint(provider, user):
    access, _refresh = await sync_to_async(provider.create_tokens)(user)
    exp = provider.handler.decode_token(access, verify=False)["exp"]
    return access, int(exp)


async def _connect(token):
    app = build_websocket_application(PATTERNS, allowed_origins=[])
    comm = WebsocketCommunicator(
        app,
        "/ws/watch/42",
        headers=[(b"authorization", f"Bearer {token}".encode())],
    )
    connected, detail = await comm.connect()
    return StreamClient(
        comm, connected=connected, close_code=None if connected else detail
    )


async def _until_closed(sock, timeout):
    """Answer pings like a live client; return (close code, frames seen)."""
    frames = []
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        left = deadline - asyncio.get_running_loop().time()
        assert left > 0, f"socket still open after {timeout}s; saw {frames}"
        message = await sock.communicator.receive_output(timeout=left)
        if message["type"] == "websocket.close":
            return message.get("code"), frames
        frame = wire.parse_frame(json.loads(message["text"]))
        if frame.type == wire.PING:
            await sock.send(wire.PONG)
            continue
        frames.append(frame)


async def _alive_for(sock, seconds):
    """Pong through ``seconds`` of heartbeat; fail if the server closes."""
    deadline = asyncio.get_running_loop().time() + seconds
    pings = 0
    while (left := deadline - asyncio.get_running_loop().time()) > 0:
        if await sock.communicator.receive_nothing(timeout=min(left, 0.1)):
            continue
        message = await sock.communicator.receive_output(timeout=1)
        assert message["type"] != "websocket.close", (
            f"closed {message.get('code')} while the token was valid"
        )
        frame = wire.parse_frame(json.loads(message["text"]))
        if frame.type == wire.PING:
            pings += 1
            await sock.send(wire.PONG)
    return pings


async def test_the_middleware_hands_the_consumer_an_exp(provider, user):
    token, exp = await _mint(provider, user)
    seen = {}

    async def record(scope, stream_key):
        seen.update(scope["stapel_claims"])
        return True

    class Recording(Watched):
        authorizer = staticmethod(record)

    app = build_websocket_application(
        [path("ws/watch/<workspace_id>", Recording.as_asgi())], allowed_origins=[]
    )
    comm = WebsocketCommunicator(
        app, "/ws/watch/42", headers=[(b"authorization", f"Bearer {token}".encode())]
    )
    connected, _ = await comm.connect()
    assert connected
    assert seen.get("exp") == exp
    await comm.disconnect()


async def test_a_real_token_closes_4401_at_the_next_tick_after_exp(
    provider, user, beating, clock
):
    token, exp = await _mint(provider, user)
    sock = await _connect(token)
    assert sock.connected
    assert await _alive_for(sock, 1.5) >= 1

    clock.at(exp)
    code, frames = await _until_closed(sock, TICKS)
    assert code == CLOSE_UNAUTHENTICATED
    assert frames == []


async def test_a_frame_after_exp_is_not_processed(provider, user, clock):
    """Heartbeat far away: the frame itself must meet the expired token."""
    token, exp = await _mint(provider, user)
    sock = await _connect(token)
    assert sock.connected
    assert (await sock.hello()).type == wire.WELCOME

    clock.at(exp + 1)
    await sock.send(wire.HELLO, {})
    code, frames = await _until_closed(sock, 2)
    assert code == CLOSE_UNAUTHENTICATED
    assert [f.type for f in frames] == []


async def test_one_second_before_exp_the_socket_lives(
    provider, user, beating, clock
):
    token, exp = await _mint(provider, user)
    sock = await _connect(token)
    assert sock.connected

    clock.at(exp - 1)
    assert await _alive_for(sock, TICKS) >= 2
    assert (await sock.hello()).type == wire.WELCOME
    await sock.close()


async def test_at_exp_exactly_the_socket_closes_no_leeway(
    provider, user, clock
):
    """Core verifies with no leeway (PyJWT: expired when ``exp <= now``);
    the socket agrees, so it never outlives what the handshake would admit."""
    token, exp = await _mint(provider, user)
    sock = await _connect(token)
    assert sock.connected

    clock.at(exp)
    await sock.send(wire.HELLO, {})
    code, frames = await _until_closed(sock, 2)
    assert code == CLOSE_UNAUTHENTICATED
    assert frames == []


async def test_a_real_short_token_expires_on_the_wall_clock_and_cannot_reconnect(
    provider, user, beating, settings
):
    """No clock fakes at all: a one-second token, real time, real handshake."""
    settings.JWT_ACCESS_TOKEN_LIFETIME = 2
    provider.reset()
    token, exp = await _mint(provider, user)
    sock = await _connect(token)
    assert sock.connected

    code, _frames = await _until_closed(sock, (exp - time.time()) + TICKS)
    assert code == CLOSE_UNAUTHENTICATED
    assert time.time() >= exp

    again = await _connect(token)
    assert not again.connected
    assert again.close_code == CLOSE_UNAUTHENTICATED
