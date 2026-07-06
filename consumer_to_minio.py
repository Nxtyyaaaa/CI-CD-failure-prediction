import json
from io import BytesIO

from kafka import KafkaConsumer
from minio import Minio

from config.settings import (
    REDPANDA_BOOTSTRAP,
    TOPIC,
    MINIO_ENDPOINT,
    MINIO_ACCESS_KEY,
    MINIO_SECRET_KEY,
    RAW_BUCKET,
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=REDPANDA_BOOTSTRAP,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

count = 0

print("Listening for messages...")

for message in consumer:

    data = message.value

    project = data["project"]
    pair = data["pair"]

    object_name = f"{project}/{pair}.json"

    json_bytes = json.dumps(data, indent=2).encode("utf-8")

    client.put_object(
        RAW_BUCKET,
        object_name,
        BytesIO(json_bytes),
        length=len(json_bytes),
        content_type="application/json",
    )

    count += 1

    print(f"[{count}] Stored {object_name}")

print("Done.")