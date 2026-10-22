"""An open socket keeps its stream only while authorize() keeps saying yes.

The verdict given at connect used to last for the life of the socket: a
subscriber who never re-sent ``hello`` kept receiving after losing access,
unless the module called ``revoke()`` on every path that withdraws it.
"""
from stapel_realtime import envelope as wire
from stapel_realtime.close_codes import CLOSE_FORBIDDEN, TERMINAL_CLOSE_CODES
from stapel_realtime.consumers import EphemeralStreamConsumer
from stapel_realtime.testing import open_stream

WS_KWARGS = {"workspace_id": "42"}


def _consumer(verdicts, **attrs):
    async def authorizer(scope, stream_key):
        verdict = verdicts.pop(0) if len(verdicts) > 1 else verdicts[0]
        if isinstance(verdict, Exception):
            raise verdict
        return verdict

    return type(
        "Consumer",
        (EphemeralStreamConsumer,),
        {
            "module": "recordings",
            "scope_type": "ws",
            "stream_key_kwarg": "workspace_id",
            "authorizer": staticmethod(authorizer),
            **attrs,
        },
    )


class TestPeriodicReauthorization:
    async def test_a_silent_subscriber_loses_the_stream_within_the_cache_window(
        self, user, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "AUTHORIZE_CACHE_S": 0.2}
        socket = await open_stream(
            _consumer([True, False]), user=user, url_kwargs=WS_KWARGS
        )
        # No hello, no frame of any kind: only the periodic re-check can see it.
        frame = await socket.expect(wire.ERROR, timeout=3)
        assert frame.payload["code"] == wire.ERROR_UNAUTHORIZED
        code = await socket.wait_closed(timeout=3)
        assert code == CLOSE_FORBIDDEN
        assert code in TERMINAL_CLOSE_CODES

    async def test_a_still_authorized_subscriber_keeps_the_stream(
        self, user, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "AUTHORIZE_CACHE_S": 0.1}
        socket = await open_stream(_consumer([True]), user=user, url_kwargs=WS_KWARGS)
        assert await socket.receive_nothing(timeout=0.5)
        await socket.hello()
        await socket.close()

    async def test_an_authorizer_that_fails_mid_socket_closes_non_terminal(
        self, user, settings
    ):
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "AUTHORIZE_CACHE_S": 0.2}
        socket = await open_stream(
            _consumer([True, RuntimeError("capability store down")]),
            user=user,
            url_kwargs=WS_KWARGS,
        )
        code = await socket.wait_closed(timeout=3)
        assert code == 1011
        assert code not in TERMINAL_CLOSE_CODES


class TestWriteFramesReauthorize:
    async def test_a_write_frame_is_refused_once_access_is_gone(self, user, settings):
        # A long cache: only the uncached per-write check can see the change.
        settings.STAPEL_REALTIME = {"HEARTBEAT_S": 3600, "AUTHORIZE_CACHE_S": 300}
        handled = []

        async def on_poke(self, frame):
            handled.append(frame)

        consumer = _consumer(
            [True, True, False],
            reauthorize_frames=frozenset({"poke"}),
            on_poke=on_poke,
            frame_handlers=lambda self: {
                **EphemeralStreamConsumer.frame_handlers(self),
                "poke": self.on_poke,
            },
        )
        socket = await open_stream(consumer, user=user, url_kwargs=WS_KWARGS)
        await socket.send("poke", {})   # second verdict: allowed
        assert await socket.receive_nothing()
        await socket.send("poke", {})   # third verdict: gone
        frame = await socket.expect(wire.ERROR)
        assert frame.payload["code"] == wire.ERROR_UNAUTHORIZED
        assert await socket.wait_closed() == CLOSE_FORBIDDEN
        assert len(handled) == 1, "the refused write must not reach its handler"
