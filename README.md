# Real-Time Ingestion Pipeline with Schema Drift Handling

A beginner-friendly Data Science project that simulates IoT sensor data, streams it through **Apache Kafka**, handles changing JSON schemas, and stores clean records in **SQLite**.

## Project flow

```text
Sensor data generator
        |
        v
   Kafka Producer
        |
        v
 Kafka topic: sensor-data
        |
        v
   Kafka Consumer
        |
        v
 Schema normalization + validation
        |
        v
   SQLite database
```

## Features

- Generates sensor readings continuously.
- Sends JSON messages to Kafka.
- Demonstrates schema drift using two message versions:
  - **Version 1:** `device_id`, `temperature`, `humidity`
  - **Version 2:** adds `location` and `battery_level`
- Handles fields that are missing or newly added.
- Preserves unknown fields in an `extra_fields` JSON column.
- Checks required values and safely skips invalid messages.
- Stores normalized records in `data/sensor_data.db`.

## Requirements

- Windows 10/11
- Python 3.10 or newer
- Docker Desktop with Docker Compose
- Visual Studio Code (recommended)

## 1. Download and open the project

Extract the ZIP file. Open the extracted `Real_Time_Ingestion_Pipeline` folder in VS Code.

Open the VS Code terminal in that folder.

## 2. Create and activate a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks activation, run this in the same terminal, then activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

## 3. Install Python packages

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

## 4. Start Kafka

Make sure Docker Desktop is running. In the project folder, run:

```powershell
docker compose up -d
```

Check the container:

```powershell
docker compose ps
```

Create the Kafka topic (run once):

```powershell
docker exec -it my-kafka /opt/kafka/bin/kafka-topics.sh --create --topic sensor-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

If it says the topic already exists, that is okay.

To list topics:

```powershell
docker exec -it my-kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## 5. Run the consumer first

Open **Terminal 1** in VS Code:

```powershell
.\.venv\Scripts\Activate.ps1
python src/consumer.py
```

The consumer waits for messages, normalizes both schema versions, and saves valid readings to SQLite.

## 6. Run the producer

Open **Terminal 2** in VS Code (keep the consumer running):

```powershell
.\.venv\Scripts\Activate.ps1
python src/producer.py
```

The producer sends a new reading every two seconds. It alternates between schema versions 1 and 2 so you can see schema drift handling.

Press `Ctrl + C` in each terminal to stop the programs.

## 7. View saved data

After the consumer has received some messages, open another terminal and run:

```powershell
python src/view_data.py
```

You should see saved records, including `schema_version`, `location`, `battery_level`, and `extra_fields`.

The database is created automatically at `data/sensor_data.db`.

## Example messages

Version 1:

```json
{
  "schema_version": 1,
  "device_id": "D101",
  "temperature": 25.09,
  "humidity": 48
}
```

Version 2 (new fields added):

```json
{
  "schema_version": 2,
  "device_id": "D101",
  "temperature": 26.2,
  "humidity": 51,
  "location": "Mumbai",
  "battery_level": 87
}
```

The consumer converts both versions into one consistent format before saving them.

## Project folder structure

```text
Real_Time_Ingestion_Pipeline/
├── src/
│   ├── producer.py
│   ├── consumer.py
│   ├── schema_handler.py
│   └── view_data.py
├── data/
│   └── .gitkeep
├── docker-compose.yml
├── requirements.txt
├── .gitignore
├── LICENSE
└── README.md
```

## Stop Kafka

```powershell
docker compose down
```

To remove Kafka's stored data as well (this deletes the local Kafka volume):

```powershell
docker compose down -v
```

## Upload to GitHub

1. Create a new repository on GitHub, for example `real-time-ingestion-pipeline`.
2. Extract this ZIP file.
3. Open the extracted folder in VS Code.
4. Do **not** upload `.venv`, database files, or secrets.
5. In the VS Code terminal, run:

```powershell
git init
git add .
git commit -m "Initial real-time ingestion pipeline project"
git branch -M main
git remote add origin https://github.com/YOUR-USERNAME/real-time-ingestion-pipeline.git
git push -u origin main
```

Replace `YOUR-USERNAME` with your GitHub username. Create the GitHub repository first, and leave it empty (do not add a README there, because this project already has one).

## Important notes

- Kafka must be running before the producer and consumer can connect.
- Run the consumer and producer in separate terminals.
- The `DeprecationWarning` seen with some versions of `kafka-python` may appear for the JSON deserializer; it is a warning, not a runtime failure.
- This project is a learning/demo project and uses a single local Kafka broker, not a production deployment.
