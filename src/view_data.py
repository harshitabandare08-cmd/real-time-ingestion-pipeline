"""Display the latest sensor records saved in SQLite."""
import sqlite3
from pathlib import Path

DATABASE_PATH = Path(__file__).resolve().parent.parent / "data" / "sensor_data.db"


def main() -> None:
    if not DATABASE_PATH.exists():
        print("Database not found yet. Run the consumer and producer first.")
        return

    with sqlite3.connect(DATABASE_PATH) as connection:
        rows = connection.execute(
            """
            SELECT id, schema_version, device_id, temperature, humidity,
                   location, battery_level, received_at
            FROM sensor_readings
            ORDER BY id DESC
            LIMIT 20
            """
        ).fetchall()

    if not rows:
        print("No sensor readings saved yet.")
        return

    headings = (
        "ID", "Schema", "Device", "Temp", "Humidity",
        "Location", "Battery", "Received at"
    )
    print(" | ".join(headings))
    print("-" * 115)
    for row in reversed(rows):
        print(" | ".join(str(value) if value is not None else "-" for value in row))


if __name__ == "__main__":
    main()
