# WikiPulse

A local data engineering project that collects live Wikimedia change events, stores them in an Apache Iceberg table, and turns them into tested analytics tables and a dashboard.

## Architecture

```mermaid
flowchart LR
    A[Wikimedia EventStreams] --> B[Python producer]
    B --> C[Redpanda]
    C --> D[Python bronze writer]
    D --> E[Iceberg bronze on SeaweedFS]
    E --> F[DuckDB copy of bronze]
    F --> G[dbt silver and gold]
    G --> H[Streamlit dashboard]
    I[Dagster] -. runs .-> F
    I -. runs .-> G
```

Ingestion is streaming. Analytics are refreshed in batches.

## Stack

Python, Redpanda, Apache Iceberg (PyIceberg), SeaweedFS, DuckDB, dbt, Dagster, Streamlit, Docker Compose.

## Design decisions

- **Raw data is kept.** Bronze stores each event's original JSON.
- **At-least-once writing.** The bronze writer saves a batch before committing its Kafka offsets. A crash between the two can repeat a batch.
- **Deduplication.** The silver model keeps one row per event ID.
- **Data tests.** dbt checks for missing values and duplicate keys.
- **Separate environments.** Dagster has its own because of a `protobuf` version conflict with dbt.

## Sample run

One local run on 27 Nov 2026 showed 55,000 events from 185 wikis, with 48.8% flagged as bot changes. This is a small sample, not a measure of long-term activity.

![Dashboard](docs/dashboard.png)

![Dagster run timeline](docs/dagster-run.png)

## Run it (Windows Command Prompt)

You need Docker Desktop and Python. The project was built with Python 3.14.

```bat
python -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
docker compose up -d
docker compose exec redpanda rpk topic create wiki.edits -p 3
```

Collect events. Leave this running:

```bat
set WIKI_CONTACT=your-email-or-project-url
python ingestion\producer.py
```

In a second window, from the project folder, save them to Iceberg. Press Ctrl+C when you have enough:

```bat
.venv\Scripts\activate
python ingestion\bronze_writer.py
```

Build the analytics and open the dashboard:

```bat
python ingestion\load_bronze.py
dbt build --project-dir transform --profiles-dir transform
python -m streamlit run dashboard\app.py
```

### Optional: Dagster

Open a new window in the project folder:

```bat
python -m venv .venv-dagster
.venv-dagster\Scripts\activate
python -m pip install -r requirements-dagster.txt
dagster dev -f orchestration\definitions.py -p 3333
```

## Limitations and next steps

- This is a local learning setup. The storage credentials in the code are for local use only.
- The producer does not save its resume position across restarts, and does not guarantee delivery if it crashes.
- Silver and gold live in DuckDB and are fully rebuilt on each run. Incremental processing is a next step.
- Small Iceberg files are not compacted.
- Redpanda and SeaweedFS image versions are not pinned yet.
