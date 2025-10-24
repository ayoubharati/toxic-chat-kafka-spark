from kafka import KafkaProducer
import json, time, random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

messages = [
    {"user":"Alice","text":"Hello!"},
    {"user":"Bob","text":"You're an idiot!"},  # toxic
]

while True:
    msg = random.choice(messages)
    producer.send('chat-messages', value=msg)
    print(f"Sent: {msg}")
    time.sleep(2)
