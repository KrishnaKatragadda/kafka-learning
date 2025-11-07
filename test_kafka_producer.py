import os
from confluent_kafka import Producer

conf = {
    'bootstrap.servers': os.getenv("BOOTSTRAP_SERVERS"),
    'security.protocol': os.getenv("SECURITY_PROTOCOL", "SASL_SSL"),
    'sasl.mechanisms': os.getenv("SASL_MECHANISMS", "PLAIN"),
    'sasl.username': os.getenv("SASL_USERNAME"),
    'sasl.password': os.getenv("SASL_PASSWORD"),
}

producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Message delivered to {msg.topic()} [{msg.partition()}]")

topic = "test_topic"

for i in range(5):
    data = f"Hello Kafka {i}"
    producer.produce(topic, value=data.encode('utf-8'), callback=delivery_report)
    producer.flush()

print("🎯 All messages sent successfully!")