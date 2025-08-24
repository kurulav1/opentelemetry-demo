import os
import time
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from opentelemetry import trace

app = FastAPI()
bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "demo-topic")
retries = int(os.getenv("STARTUP_RETRIES", "30"))
producer = None
for i in range(retries):
    try:
        producer = KafkaProducer(bootstrap_servers=bootstrap)
        break
    except NoBrokersAvailable:
        time.sleep(1)
if producer is None:
    raise SystemExit(1)
tracer = trace.get_tracer(__name__)

class Payload(BaseModel):
    value: str

@app.post("/produce")
def produce(payload: Payload):
    with tracer.start_as_current_span("kafka.produce"):
        try:
            fut = producer.send(topic, payload.value.encode("utf-8"))
            fut.get(timeout=10)
            return {"status": "ok"}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))
