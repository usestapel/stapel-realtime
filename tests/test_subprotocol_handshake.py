"""The handshake answer selects a subprotocol when the client offered one.

A browser passes a token as ``new WebSocket(url, ["bearer", token])`` and, by
RFC 6455 and the WHATWG API, fails the connection unless the server's answer
names one of the offered values. The answer names the scheme, never the token.

Everything here goes through ``build_websocket_application`` with core's real
JWT middleware and a token minted by core. The client is Channels'
``WebsocketCommunicator``, not a browser: the assertion is on the ASGI
``websocket.accept`` message.
"""
import inspect
import logging

import pytest
from asgiref.sync import sync_to_async
from channels.generic.websocket import AsyncWebsocketConsumer
from channels.testing.websocket import WebsocketCommunicator
from django.urls import path

from stapel_realtime.asgi import build_websocket_application
from stapel_realtime.close_codes import CLOSE_FORBIDDEN, CLOSE_UNAUTHENTICATED
from stapel_realtime.consumers import (
    EphemeralStreamConsumer,
    ResumableStreamConsumer,
)

pytestmark = pytest.mark.django_db(transaction=True)


async def _allow(scope, stream_key):
    return True


class Ephemeral(EphemeralStreamConsumer):
    module = "recordings"
    scope_type = "ws"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(_allow)


class Resumable(ResumableStreamConsumer):
    module = "recordings"
    scope_type = "ws"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(_allow)

    async def get_current_seq(self):
        return 0

    async def get_events_after(self, last_seq, limit):
        return []


CONSUMERS = pytest.mark.parametrize(
    "consumer", [Ephemeral, Resumable], ids=["ephemeral", "resumable"]
)


@pytest.fixture
def provider(settings):
    from stapel_core.django.jwt.provider import jwt_provider

    settings.JWT_ACCESS_TOKEN_LIFETIME = 3600
    jwt_provider.reset()
    yield jwt_provider
    jwt_provider.reset()


async def _mint(provider, user):
    access, _refresh = await sync_to_async(provider.create_tokens)(user)
    return access


def _communicator(consumer, subprotocols=None, query="", headers=None):
    app = build_websocket_application(
        [path("ws/s/<workspace_id>", consumer.as_asgi())], allowed_origins=[]
    )
    return WebsocketCommunicator(
        app, f"/ws/s/42{query}", subprotocols=subprotocols, headers=headers
    )


async def _handshake(communicator):
    """The server's first ASGI message, whole: accept or close."""
    await communicator.send_input({"type": "websocket.connect"})
    message = await communicator.receive_output(timeout=2)
    if message["type"] == "websocket.accept":
        await communicator.disconnect()
    return message


@CONSUMERS
async def test_bearer_pair_is_answered_with_the_scheme(
    consumer, provider, user, caplog
):
    token = await _mint(provider, user)
    with caplog.at_level(logging.DEBUG):
        message = await _handshake(_communicator(consumer, ["bearer", token]))
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] == "bearer"
    assert token not in str(message)
    assert token not in caplog.text


@CONSUMERS
@pytest.mark.parametrize(
    "offer, selected",
    [
        (["chat.v1", "bearer", "{token}"], "bearer"),
        (["bearer", "{token}", "chat.v1"], "bearer"),
        (["Bearer", "{token}"], "Bearer"),
        (["jwt", "{token}"], "jwt"),
        (["access_token", "{token}"], "access_token"),
        (["bearer.{token}", "bearer"], "bearer"),
    ],
)
async def test_the_selected_value_is_an_offered_scheme_name(
    consumer, offer, selected, provider, user
):
    token = await _mint(provider, user)
    offered = [value.format(token=token) for value in offer]
    message = await _handshake(_communicator(consumer, offered))
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] == selected
    assert token not in str(message)


@CONSUMERS
async def test_dotted_offer_alone_selects_nothing(consumer, provider, user):
    """``["bearer.<token>"]`` authenticates, but the only value on offer holds
    the token, so none is selected."""
    token = await _mint(provider, user)
    message = await _handshake(_communicator(consumer, [f"bearer.{token}"]))
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] is None
    assert token not in str(message)


@CONSUMERS
async def test_token_before_scheme_is_not_a_credential(consumer, provider, user):
    """``[<token>, "bearer"]``: core reads the value after the scheme."""
    token = await _mint(provider, user)
    message = await _handshake(_communicator(consumer, [token, "bearer"]))
    assert message["type"] == "websocket.close"
    assert message["code"] == CLOSE_UNAUTHENTICATED


@CONSUMERS
@pytest.mark.parametrize("token_value", ["not-a-jwt", "expired"])
async def test_bad_token_is_refused_before_accept(
    consumer, token_value, provider, user, settings
):
    if token_value == "expired":
        settings.JWT_ACCESS_TOKEN_LIFETIME = -60
        provider.reset()
        token_value = await _mint(provider, user)
    message = await _handshake(_communicator(consumer, ["bearer", token_value]))
    assert message["type"] == "websocket.close"
    assert message["code"] == CLOSE_UNAUTHENTICATED
    assert token_value not in str(message)


@CONSUMERS
async def test_forbidden_stream_is_still_refused_before_accept(
    consumer, provider, user
):
    class Denied(consumer):
        authorizer = None

    token = await _mint(provider, user)
    message = await _handshake(_communicator(Denied, ["bearer", token]))
    assert message["type"] == "websocket.close"
    assert message["code"] == CLOSE_FORBIDDEN


@CONSUMERS
@pytest.mark.parametrize("offer", [None, ["chat.v1"]], ids=["none", "no-scheme"])
@pytest.mark.parametrize("channel", ["header", "query"])
async def test_without_a_scheme_on_offer_nothing_is_selected(
    consumer, offer, channel, provider, user, settings
):
    settings.STAPEL_WS_ALLOW_QUERY_TOKEN = True
    token = await _mint(provider, user)
    if channel == "header":
        communicator = _communicator(
            consumer, offer, headers=[(b"authorization", f"Bearer {token}".encode())]
        )
    else:
        communicator = _communicator(consumer, offer, query=f"?token={token}")
    message = await _handshake(communicator)
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] is None


class _ZeroArgument:
    async def accept(self):
        await super().accept(subprotocol="chat.v1")


class _HeadersOnly:
    async def accept(self, headers=None):
        await super().accept(subprotocol="chat.v1")


class _DefaultValue:
    async def accept(self, subprotocol="chat.v1", **kwargs):
        await super().accept(subprotocol=subprotocol, **kwargs)


class _SetDefault:
    async def accept(self, *args, **kwargs):
        kwargs.setdefault("subprotocol", "chat.v1")
        await super().accept(*args, **kwargs)


class _Explicit:
    async def accept(self, *args, **kwargs):
        await super().accept(subprotocol="chat.v1")


class _PassesNothing:
    async def accept(self):
        await super().accept()


async def _overridden(consumer, override, channel, provider, user):
    """The handshake of ``consumer`` with a host's ``accept`` override."""

    class Host(override, consumer):
        pass

    token = await _mint(provider, user)
    if channel == "subprotocol":
        return await _handshake(_communicator(Host, ["bearer", token, "chat.v1"]))
    return await _handshake(
        _communicator(
            Host,
            ["chat.v1"],
            headers=[(b"authorization", f"Bearer {token}".encode())],
        )
    )


@CONSUMERS
@pytest.mark.parametrize("channel", ["subprotocol", "header"])
@pytest.mark.parametrize(
    "override",
    [_ZeroArgument, _HeadersOnly, _DefaultValue, _SetDefault, _Explicit],
)
async def test_a_host_override_of_accept_wins(
    consumer, override, channel, provider, user
):
    message = await _overridden(consumer, override, channel, provider, user)
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] == "chat.v1"


@CONSUMERS
async def test_an_override_that_passes_nothing_gets_the_scheme(
    consumer, provider, user
):
    message = await _overridden(
        consumer, _PassesNothing, "subprotocol", provider, user
    )
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] == "bearer"


class _PositionalHeaders:
    async def accept(self, subprotocol=None):
        await super().accept("chat.v1", [(b"x-a", b"1")])


@pytest.mark.skipif(
    "headers" not in inspect.signature(AsyncWebsocketConsumer.accept).parameters,
    reason="this Channels version's accept() has no headers parameter",
)
@CONSUMERS
async def test_a_host_override_may_pass_headers_positionally(
    consumer, provider, user
):
    message = await _overridden(
        consumer, _PositionalHeaders, "subprotocol", provider, user
    )
    assert message["type"] == "websocket.accept"
    assert message["subprotocol"] == "chat.v1"
    assert list(message["headers"]) == [(b"x-a", b"1")]


def test_the_scheme_names_are_the_ones_core_reads():
    from stapel_core.django.jwt import channels as core_channels

    from stapel_realtime import consumers

    assert consumers._AUTH_SUBPROTOCOLS == core_channels._SUBPROTOCOL_SCHEMES
