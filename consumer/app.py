import os
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from opentelemetry import trace

bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "demo-topic")
retries = int(os.getenv("STARTUP_RETRIES", "30"))
consumer = None
for i in range(retries):
    try:
        consumer = KafkaConsumer(topic, bootstrap_servers=bootstrap, auto_offset_reset="earliest", enable_auto_commit=True, group_id="demo-group")
        break
    except NoBrokersAvailable:
        time.sleep(1)
if consumer is None:
    raise SystemExit(1)
tracer = trace.get_tracer(__name__)

def process(value: bytes):
    time.sleep(0.05)
    return value.decode("utf-8").upper()

if __name__ == "__main__":
    for msg in consumer:
        with tracer.start_as_current_span("kafka.consume") as span:
            span.set_attribute("partition", msg.partition)
            span.set_attribute("offset", msg.offset)
            with tracer.start_as_current_span("business.process"):
                _ = process(msg.value)
