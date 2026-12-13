"""Generate sensor readings and publish them to the Kafka topic."""
import json
import random
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "sensor-data"


def make_sensor_reading(count: int) -> dict:
    """Alternate between old and expanded message schemas."""
    common = {
        "device_id": "D101",
        "temperature": round(random.uniform(20, 40), 2),
        "humidity": random.randint(40, 80),
    }

    if count % 2 == 0:
        # Schema version 1: original fields
        return {"schema_version": 1, **common}

    # Schema version 2: new fields have been added (schema drift)
    return {
        "schema_version": 2,
        **common,
        "location": random.choice(["Mumbai", "Virar", "Pune"]),
        "battery_level": random.randint(50, 100),
    }


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        retries=5,
    )

    print("Connected to Kafka. Sending sensor readings...")
    print("Press Ctrl+C to stop.")

    count = 0
    try:
        while True:
            count += 1
            reading = make_sensor_reading(count)
            future = producer.send(TOPIC, value=reading)
            try:
                future.get(timeout=10)
                print(f"Sent schema v{reading['schema_version']}: {reading}")
            except KafkaError as error:
                print(f"Could not send message: {error}")

            time.sleep(2)
    except KeyboardInterrupt:
        print("\nProducer stopped.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
