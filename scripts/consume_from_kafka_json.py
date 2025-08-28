from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'test_topic',
    bootstrap_servers=['192.168.100.14:9094'],  # replace with your broker IP
    auto_offset_reset='earliest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Consuming messages...")

for msg in consumer:
    print(msg.value)
