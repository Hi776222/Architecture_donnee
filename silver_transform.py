import json
import re
from minio import Minio
from io import BytesIO

client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

BRONZE = "bronze-articles"
SILVER = "silver-articles"

if not client.bucket_exists(SILVER):
    client.make_bucket(SILVER)

print("🧼 Silver Layer started...")

def clean_text(text):
    if not text:
        return ""
    text = re.sub(r'<.*?>', '', str(text))
    text = text.lower()
    re.sub(r'\s+', ' ', text)
    return text.strip()

objects = client.list_objects(BRONZE, recursive=True)

for obj in objects:
    try:
        response = client.get_object(BRONZE, obj.object_name)
        
        # Read the entire response data
        response_data = response.read()
        
        # Now decode and parse JSON
        data = json.loads(response_data.decode("utf-8"))
        
        response.close()
        response.release_conn()

        cleaned_article = {
            "title": clean_text(data.get("title")),
            "content": clean_text(data.get("content")),
            "source": data.get("source"),
            "url": data.get("url"),
            "published_date": data.get("published_date")
        }

        name = obj.object_name.replace(".json", "_clean.json")
        
        # Convert cleaned article to JSON bytes
        json_bytes = json.dumps(cleaned_article).encode("utf-8")

        client.put_object(
            SILVER,
            name,
            BytesIO(json_bytes),  # Use BytesIO to create a stream
            length=len(json_bytes),
            content_type='application/json'
        )

        print("✅ Cleaned:", name)

    except Exception as e:
        print(f"❌ Error processing {obj.object_name}: {type(e).__name__} - {e}")