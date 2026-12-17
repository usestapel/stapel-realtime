"""A stand-in for a module's row — the thing the signal describes."""
from django.db import models


class Beat(models.Model):
    label = models.CharField(
        max_length=64, help_text="Which emit run wrote this row."
    )
    created_at = models.DateTimeField(
        auto_now_add=True, help_text="When the row was committed."
    )


class Entry(models.Model):
    """A journal row: the durable half of a resumable stream."""

    stream = models.CharField(max_length=64, help_text="Stream key the row belongs to.")
    seq = models.PositiveIntegerField(help_text="Position in the stream's journal.")
    body = models.CharField(max_length=64, help_text="Payload the frame carries.")

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["stream", "seq"], name="e2e_entry_stream_seq")
        ]
