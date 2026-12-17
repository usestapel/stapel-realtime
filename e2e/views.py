"""Emit endpoints — a module's call site, reduced to its essentials.

``/emit`` does what ``mutate_and_emit()`` does: writes a row inside
``transaction.atomic()`` and calls ``stapel_core.comm.signal()``, which
schedules delivery on commit through the transport this library registers.
``/emit-rollback`` does the same and then raises, which is the whole point of
the on_commit hook: the signal must not describe a row that never landed.

The emit endpoints import nothing from ``stapel_realtime``: a module that
only emits depends on the core and nothing else, which is the split the whole
design rests on. ``/append`` is the exception by nature: a journal module
fans out with ``deliver_frame``.
"""
import json
import time

from django.db import transaction
from django.http import JsonResponse
from django.views.decorators.csrf import csrf_exempt

from stapel_core.comm import signal

from .models import Beat


def health(request):
    return JsonResponse({"ok": True})


@csrf_exempt
def emit(request):
    body = json.loads(request.body or b"{}")
    stream = body["stream"]
    count = int(body.get("count", 1))
    signal_type = body.get("type", "beat.tick")

    started = time.monotonic()
    with transaction.atomic():
        for index in range(count):
            beat = Beat.objects.create(label=f"{signal_type}-{index}")
            signal(stream, signal_type, {"beat_id": beat.pk, "index": index})
    return JsonResponse(
        {"emitted": count, "seconds": round(time.monotonic() - started, 4)}
    )


class _Rollback(Exception):
    pass


@csrf_exempt
def emit_rollback(request):
    body = json.loads(request.body or b"{}")
    try:
        with transaction.atomic():
            Beat.objects.create(label="doomed")
            signal(body["stream"], "beat.doomed", {"doomed": True})
            raise _Rollback()
    except _Rollback:
        pass
    return JsonResponse({"rolled_back": True})


@csrf_exempt
def append(request):
    """Store first, fan out on commit: what a journal module does.

    SQLite takes its write lock at the first write and holds it to the
    commit, so ``seq`` allocation is serialized with the commit (the
    precondition MODULE.md states). ``count`` rows go in one request, each
    in its own transaction, each fanned out after its own commit.
    """
    from django.db.models import Max

    from stapel_realtime.delivery import deliver_frame

    from .models import Entry

    body = json.loads(request.body or b"{}")
    stream = body["stream"]
    seqs = []
    for _ in range(int(body.get("count", 1))):
        with transaction.atomic():
            Beat.objects.create(label="lock")  # take the write lock first
            top = Entry.objects.filter(stream=stream).aggregate(top=Max("seq"))["top"] or 0
            entry = Entry.objects.create(stream=stream, seq=top + 1, body=f"e{top + 1}")
            transaction.on_commit(
                lambda e=entry: deliver_frame(stream, {"body": e.body}, seq=e.seq)
            )
        seqs.append(entry.seq)
    return JsonResponse({"seqs": seqs})
