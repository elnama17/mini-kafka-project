from kafka import KafkaProducer
import json
import random
import time

# Kafka broker configuration
producer = KafkaProducer(
    bootstrap_servers=['192.168.100.14:9094'],  # replace with your broker IP
    value_serializer=lambda v: json.dumps(v).encode('utf-8')  # JSON serialization
)

# Simulate IoT sensor data
sensor_ids = [101, 102, 103]  # example sensor IDs

try:
    while True:
        for sensor_id in sensor_ids:
            data = {
                'sensor_id': sensor_id,
                'temperature': round(random.uniform(20.0, 30.0), 2),
                'humidity': round(random.uniform(30.0, 70.0), 2),
                'timestamp': time.time()
            }
            producer.send('test_topic', value=data)
            print(f"Sent: {data}")
        
        producer.flush()
        time.sleep(2)  # wait 2 seconds before next batch

except KeyboardInterrupt:
    print("Stopping producer...")
finally:
    producer.close()
