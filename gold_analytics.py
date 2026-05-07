import json
import re
from collections import Counter
from minio import Minio
from io import BytesIO

# =========================
# MINIO CONNECTION
# =========================
client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

SILVER = "silver-articles"
GOLD = "gold-analytics"

if not client.bucket_exists(GOLD):
    client.make_bucket(GOLD)

print("🥇 Gold Layer started...")

# =========================
# LOAD DATA
# =========================
objects = client.list_objects(SILVER, recursive=True)

all_text = []
sources = []

for obj in objects:
    try:
        response = client.get_object(SILVER, obj.object_name)
        data = json.loads(response.read().decode("utf-8"))
        response.close()
        response.release_conn()

        # collect data
        all_text.append(data.get("content", ""))
        sources.append(data.get("source", "unknown"))

    except Exception as e:
        print(f"❌ Error processing {obj.object_name}: {e}")

# =========================
# ANALYTICS
# =========================

# 🔥 TOP WORDS
words = []
for text in all_text:
    words.extend(text.split())

word_counts = Counter(words)
top_words = word_counts.most_common(10)

# 📰 ARTICLES BY SOURCE
source_counts = Counter(sources)

# =========================
# RESULT OBJECT
# =========================
analytics = {
    "top_words": top_words,
    "articles_by_source": dict(source_counts),  # Convert Counter to dict for JSON serialization
    "total_articles": len(all_text)
}

# =========================
# SAVE GOLD DATA
# =========================

# Convert analytics to JSON bytes
json_bytes = json.dumps(analytics, indent=2).encode("utf-8")

# 🔥 FIX: Wrap bytes in BytesIO
client.put_object(
    GOLD,
    "analytics.json",
    BytesIO(json_bytes),  # This is the critical fix
    length=len(json_bytes),
    content_type='application/json'
)

print("✅ Gold analytics created!")
print(json.dumps(analytics, indent=2))