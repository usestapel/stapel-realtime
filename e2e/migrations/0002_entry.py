from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("e2e", "0001_initial"),
    ]

    operations = [
        migrations.CreateModel(
            name="Entry",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("stream", models.CharField(max_length=64)),
                ("seq", models.PositiveIntegerField()),
                ("body", models.CharField(max_length=64)),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(fields=("stream", "seq"), name="e2e_entry_stream_seq")
                ],
            },
        ),
    ]
