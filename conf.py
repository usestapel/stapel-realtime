"""Settings namespace for stapel-realtime.

All configuration is read through ``realtime_settings`` (lazily, at call
time) — never via module-level ``os.getenv`` (values would freeze at import).
Resolution order per key: ``settings.STAPEL_REALTIME`` dict -> flat Django
setting of the same name -> environment variable -> default below.

The spec (tasks/stapel-realtime-design.md §4.1) names two of these axes
``REALTIME_HEARTBEAT_S`` and ``REALTIME_MAX_REPLAY``. Under the fleet's
settings canon a package's keys are unprefixed inside its own namespace, so
they are ``STAPEL_REALTIME["HEARTBEAT_S"]`` and
``STAPEL_REALTIME["MAX_REPLAY"]`` here — same axes, canonical spelling.

``URL_PREFIX`` is the one deliberate exception to that resolution order —
see :func:`url_prefix` below. It is NOT in ``defaults``: an ``AppSettings``
key falls back to the bare Django setting of the same name, and every
stapel service already defines a bare ``URL_PREFIX`` for its own HTTP mount
(``"chat/"``, ...). Fleet-measured: with no namespaced value, this module's
W004 check was silently judging websocket routes against that unrelated
HTTP prefix on every deployment, and nothing was ever mounted from the
value operators thought they had set.
"""
import math

from stapel_core.conf import AppSettings

realtime_settings = AppSettings(
    "STAPEL_REALTIME",
    defaults={
        # ── liveness ─────────────────────────────────────────────────────
        # Seconds from one server-initiated ``ping`` to the next, advertised
        # to the client in ``welcome`` (``heartbeat_s``). Each tick also
        # re-checks the JWT's ``exp`` (spec §6.4): a socket that outlives its
        # token is a session with a revoked credential. 0 disables both — a
        # warning-level system check, never silently.
        "HEARTBEAT_S": 25,
        # Seconds to wait for the client's ``pong`` before closing 4408, on
        # a clock of its own (it never delays the next ping); advertised in
        # ``welcome`` (``heartbeat_timeout_s``).
        "HEARTBEAT_TIMEOUT_S": 10,
        # ── resumable streams ────────────────────────────────────────────
        # Widest resume gap replayed inline. A wider gap answers a ``resync``
        # frame (not an ``error``); the client re-hydrates over HTTP and the
        # socket stays open. There is no infinite rewind by design
        # (substrate §1.7).
        "MAX_REPLAY": 500,
        # ── backpressure ─────────────────────────────────────────────────
        # Outbound frames buffered per socket before the substrate gives up
        # on a slow reader and closes 4413. The producer never waits on a
        # slow client (substrate §1.8); the client resyncs on reconnect.
        "SEND_QUEUE_SIZE": 100,
        # ── authorization ────────────────────────────────────────────────
        # Seconds an ``authorize()`` verdict is reused for the same
        # (user, stream) pair on re-subscription within one socket, and the
        # interval at which an open socket is re-asked uncached. Matches the
        # 30s capability cache the HTTP path already accepts (spec §6.3) —
        # the ceiling on how long a withdrawn right keeps a live stream on
        # paths that do not call revoke(). 0 = no cache; the heartbeat then
        # paces the re-check.
        "AUTHORIZE_CACHE_S": 30,
        # ── presence ─────────────────────────────────────────────────────
        # Seconds one live session counts for without a refresh. The base
        # consumer writes on connect, on every heartbeat tick and on
        # disconnect, so this is a LEASE: a worker killed mid-socket stops
        # counting one TTL later instead of leaving a user online forever.
        # It must stay above HEARTBEAT_S or a live socket lets its own lease
        # expire between two beats — realtime.W006. 0 disables the registry
        # and `realtime.is_live` then answers `live: false` for everyone,
        # which the same check reports.
        "PRESENCE_TTL_S": 60,
        # ── host assembly ────────────────────────────────────────────────
        # Exact allowed ``Origin`` values, WITH port
        # (``https://studio.example.com``, ``http://studio.localhost:8600``).
        # Empty = no origin guard, which a system check reports as a
        # warning. The port is part of the comparison on purpose: the
        # studio incident this check exists for was an allowlist entry of
        # ``studio.localhost`` never matching ``http://studio.localhost:8600``.
        "ALLOWED_ORIGINS": [],
        # ── channel layer ────────────────────────────────────────────────
        # Minimum acceptable redis ``socket_timeout`` for the channel layer,
        # in seconds; ``None`` derives it from the layer's ``expiry``.
        # redis-py >= 8 defaults socket_timeout to 5s, which kills a
        # consumer parked in BZPOPMIN (substrate §1.4).
        "LAYER_SOCKET_TIMEOUT_MIN": None,
    },
    import_strings=(),
)

#: Documented axes deliberately kept OUT of ``realtime_settings.defaults`` —
#: each one names a bare Django setting the fleet already gives an unrelated
#: meaning, so ``AppSettings``'s generic flat-setting fallback would silently
#: misread it (this is that incident's fix). Read via a dedicated function
#: instead; the contract test that pairs documented axes with real settings
#: consults this set to know the exception is deliberate, not a doc gone stale.
NON_APPSETTINGS_AXES = frozenset({"URL_PREFIX"})

#: Default when no deployment states a value at all.
URL_PREFIX_DEFAULT = "ws"


def url_prefix() -> str:
    """``STAPEL_REALTIME["URL_PREFIX"]`` — never the bare Django setting.

    Deliberately bypasses ``realtime_settings`` / ``AppSettings`` for this
    one key. That class's general flat-setting fallback is a legacy
    convenience for genuinely namespaced keys; here the bare name
    ``URL_PREFIX`` is not namespaced at all — it is the HTTP mount prefix
    every stapel service already sets for itself. Reading it as the
    websocket prefix was never correct, only silent (realtime.W004 judged
    ``ws/chat/inbox`` against ``chat/`` and never matched). See
    :func:`stapel_realtime.checks.check_bare_url_prefix` (realtime.W007)
    for the one-release warning to deployments that relied on the fallback.
    """
    from django.conf import settings

    overrides = getattr(settings, realtime_settings.namespace, None) or {}
    if "URL_PREFIX" in overrides:
        return str(overrides["URL_PREFIX"])
    return URL_PREFIX_DEFAULT


#: Longest ``HEARTBEAT_S`` / ``HEARTBEAT_TIMEOUT_S`` the server honours and
#: advertises in ``welcome``: one hour. A larger value is clamped to it.
HEARTBEAT_MAX_S = 3600.0

_HEARTBEAT_DEFAULTS = {"HEARTBEAT_S": 25.0, "HEARTBEAT_TIMEOUT_S": 10.0}


def valid_seconds(value) -> bool:
    """Is ``value`` a finite number of seconds >= 0? ``bool`` is not a number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value) and value >= 0


def _heartbeat_value(key: str) -> float:
    """The setting as seconds: invalid -> the default, above the cap -> the cap.

    ``realtime.E004`` reports an invalid value; this keeps a socket that is
    served anyway (a host that ignores check errors) off ``inf``/``NaN``.
    """
    value = getattr(realtime_settings, key)
    if not valid_seconds(value):
        return _HEARTBEAT_DEFAULTS[key]
    return min(float(value), HEARTBEAT_MAX_S)


def heartbeat_s() -> float:
    """``HEARTBEAT_S`` as a finite number of seconds in ``[0, HEARTBEAT_MAX_S]``."""
    return _heartbeat_value("HEARTBEAT_S")


def heartbeat_timeout_s() -> float:
    """``HEARTBEAT_TIMEOUT_S`` as a finite number of seconds in ``[0, HEARTBEAT_MAX_S]``."""
    return _heartbeat_value("HEARTBEAT_TIMEOUT_S")


__all__ = [
    "HEARTBEAT_MAX_S",
    "NON_APPSETTINGS_AXES",
    "URL_PREFIX_DEFAULT",
    "heartbeat_s",
    "heartbeat_timeout_s",
    "realtime_settings",
    "url_prefix",
    "valid_seconds",
]
