from kafka import KafkaConsumer
from minio import Minio
import json
import time
from io import BytesIO

consumer = KafkaConsumer(
    'news',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

bucket = "bronze-articles"

if not client.bucket_exists(bucket):
    client.make_bucket(bucket)

print("🚀 Consumer started...")

for msg in consumer:
    try:
        article = msg.value

        name = str(time.time()) + ".json"
        data = json.dumps(article).encode("utf-8")

        client.put_object(
            bucket,
            name,
            BytesIO(data),   # 🔥 FIX ICI
            len(data)
        )

        print("✅ Saved:", name)

    except Exception as e:
        print("❌ Error:", e)