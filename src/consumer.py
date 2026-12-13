"""Read Kafka messages, handle schema drift, and save clean records to SQLite."""
import json
import sqlite3
from pathlib import Path

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from schema_handler import normalize_sensor_data

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "sensor-data"
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATABASE_PATH = PROJECT_ROOT / "data" / "sensor_data.db"


def create_database() -> None:
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DATABASE_PATH) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                schema_version INTEGER NOT NULL,
                device_id TEXT NOT NULL,
                temperature REAL NOT NULL,
                humidity REAL,
                location TEXT,
                battery_level INTEGER,
                extra_fields TEXT,
                raw_data TEXT NOT NULL,
                received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )


def save_record(record: dict) -> None:
    with sqlite3.connect(DATABASE_PATH) as connection:
        connection.execute(
            """
            INSERT INTO sensor_readings
            (schema_version, device_id, temperature, humidity, location,
             battery_level, extra_fields, raw_data)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record["schema_version"],
                record["device_id"],
                record["temperature"],
                record["humidity"],
                record["location"],
                record["battery_level"],
                record["extra_fields"],
                record["raw_data"],
            ),
        )


def main() -> None:
    create_database()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="sensor-schema-drift-consumer",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )

    print("Consumer connected. Waiting for sensor data...")
    print(f"SQLite database: {DATABASE_PATH}")
    print("Press Ctrl+C to stop.")

    try:
        for message in consumer:
            try:
                normalized = normalize_sensor_data(message.value)
                save_record(normalized)
                print(
                    f"Saved schema v{normalized['schema_version']} | "
                    f"device={normalized['device_id']} | "
                    f"temperature={normalized['temperature']} | "
                    f"location={normalized['location']} | "
                    f"battery={normalized['battery_level']}"
                )
            except (ValueError, TypeError, json.JSONDecodeError) as error:
                print(f"Skipped invalid message: {error}")
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    except KafkaError as error:
        print(f"Kafka error: {error}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
