import json, time, os
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("BOOTSTRAP", "127.0.0.1:29092")
TOPIC     = os.getenv("TOPIC", "device-events")
FILE      = os.getenv("FILE", "device_data_samples.txt")
DELAY     = float(os.getenv("DELAY", "0.01"))  # 10 ms entre mensajes

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

with open(FILE, "r", encoding="utf-8") as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
            producer.send(TOPIC, rec)
            time.sleep(DELAY)
        except Exception as e:
            print("skip:", e)

print("done.")
