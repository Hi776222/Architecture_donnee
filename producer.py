from kafka import KafkaProducer
import json
from scraper import get_articles

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

articles = get_articles()

for article in articles:
    producer.send("news", article)

producer.flush()
print("✅ Sent to Kafka")