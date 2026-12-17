"""The e2e host's one consumer — an ephemeral stream anybody signed in may watch.

The capability authorizer needs a live stapel-workspaces peer, which this host
does not run; the point of the e2e is the transport, not the predicate. The
hook is still explicit — which is the property being demonstrated: nothing is
open by default, a host has to say so.
"""
from channels.db import database_sync_to_async

from stapel_realtime.consumers import (
    EphemeralStreamConsumer,
    JournalRow,
    ResumableStreamConsumer,
)


async def any_signed_in_user(scope, stream_key):
    user = scope.get("user")
    return bool(user is not None and getattr(user, "is_authenticated", False))


class E2EConsumer(EphemeralStreamConsumer):
    module = "e2e"
    scope_type = "ws"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(any_signed_in_user)


def _server_seq(stream):
    from django.db.models import Max

    from .models import Entry

    return Entry.objects.filter(stream=stream).aggregate(top=Max("seq"))["top"] or 0


def _rows(stream, after_seq, limit):
    from .models import Entry

    rows = Entry.objects.filter(stream=stream, seq__gt=after_seq).order_by("seq")[:limit]
    return [JournalRow(seq=r.seq, payload={"body": r.body}) for r in rows]


class E2EJournalConsumer(ResumableStreamConsumer):
    """The resumable stream: a journal in the database, replayed by seq."""

    module = "e2e"
    scope_type = "ws"
    topic = "journal"
    stream_key_kwarg = "workspace_id"
    authorizer = staticmethod(any_signed_in_user)

    async def get_server_seq(self) -> int:
        return await database_sync_to_async(_server_seq)(self.stream_key)

    async def get_replay_rows(self, after_seq, limit):
        return await database_sync_to_async(_rows)(self.stream_key, after_seq, limit)
