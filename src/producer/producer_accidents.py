import json
import os
import time
import pandas as pd
import math
from kafka import KafkaProducer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:29092")
TOPIC = os.getenv("ACCIDENTS_TOPIC", "accidents")
CSV_PATH = os.getenv("ACCIDENTS_CSV_PATH", "data/accidents.csv")
SLEEP_SECONDS = float(os.getenv("PRODUCER_SLEEP_SECONDS", "0.01"))
LOG_EVERY = int(os.getenv("PRODUCER_LOG_EVERY", "1000"))

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
)

df = pd.read_csv(CSV_PATH)

print(f"Loaded {len(df)} records")

for index, (_, row) in enumerate(df.iterrows(), start=1):
    record = row.to_dict()

    record = {
        k: (None if isinstance(v, float) and math.isnan(v) else v)
        for k, v in record.items()
    }

    producer.send(TOPIC, value=record)

    if LOG_EVERY > 0 and (index == 1 or index % LOG_EVERY == 0 or index == len(df)):
        print(f"Sent {index}/{len(df)} records")

    if SLEEP_SECONDS > 0:
        time.sleep(SLEEP_SECONDS)

producer.flush()
print("All data sent")
