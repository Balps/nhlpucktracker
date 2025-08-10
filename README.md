# NHL MoneyPuck Pipeline

A production-level pipeline for scraping and processing NHL predictions and odds from MoneyPuck.

## Features

- Scrapes NHL predictions and odds from MoneyPuck
- Processes and validates data
- Stores predictions in MySQL/SingleStore database
- Filters to pregame predictions and final scores; ignores live rows
- Timezone-aware scheduling (default `America/New_York`)
- Backfill mode with optional dry-run
- Heartbeat summary written to `logs/heartbeat.json`
- Robust logging, retries, and caching

## Requirements

- Python 3.9+
- MySQL/SingleStore 8.0+
- Docker and Docker Compose (optional)

## Installation

1. Create venv and install dependencies:
   ```bash
   make venv && make install
   ```
2. Copy `.env.example` to `.env` and configure environment variables
3. Run DB migration to ensure schema is ready:
   ```bash
   make migrate
   ```

## Usage

- Scrape a specific date (without DB):
  ```bash
  make scrape DATE=YYYYMMDD
  # JSON output
  make scrape-json DATE=YYYYMMDD
  ```

- Backfill last N days (dry run):
  ```bash
  make backfill-dry N=7
  ```

- Backfill last N days (writes to DB):
  ```bash
  make backfill N=7
  ```

- Run on a schedule (interval from `.env`):
  ```bash
  make schedule
  ```

- Report last pregame snapshots per game/date:
  ```bash
  python nhl_moneypuck_pipeline_v2.py --report-last-pregame --date YYYYMMDD
  ```

- Run tests:
  ```bash
  make test
  ```

## Docker (optional)

Bring up SingleStore and the pipeline:
```bash
# Ensure .env has MYSQL_ROOT_PASSWORD (or accept default)
docker compose up -d singlestore
# Once DB is ready, migrate schema
make migrate
# Run the pipeline container (uses DB_HOST=singlestore by default)
docker compose up -d pipeline
```

## Configuration

- Database: reads either `DB_*` or `MYSQL_*` variables from `.env`
- MoneyPuck: `MONEYPUCK_BASE_URL`, `MONEYPUCK_PREDICTIONS_PATH`
- Logging: `LOG_DIR` or `LOG_FILE`, `LOG_LEVEL`
- Scheduler: `SCHEDULER_START_HOUR`, `SCHEDULER_END_HOUR`, `SCHEDULER_INTERVAL`, `SCHEDULER_RETRY_ATTEMPTS`, `SCHEDULER_RETRY_DELAY`, `NO_DATA_COOLDOWN_THRESHOLD`, `NO_DATA_COOLDOWN_SECONDS`
- Cache: `CACHE_MAX_SIZE`, `CACHE_TTL`
- Timezone: `TZ` (default `America/New_York`)
- Feature flags: `USE_UPSERT=true|false`

## Heartbeat

After each successful run, a summary JSON is written to `logs/heartbeat.json` including `timestamp`, `source_date`, `total_rows`, `filtered_rows`, `inserted`, `updated`, and `duration_ms`.

## Project Structure

- `nhl_moneypuck_pipeline_v2.py`: Main pipeline script
- `test_nhl_moneypuck_pipeline.py`: Test suite
- `Dockerfile`: Container configuration
- `docker-compose.yml`: Docker Compose configuration
- `requirements.txt`: Python dependencies
- `.env`: Environment variables
- `logs/`: Log files directory
- `Makefile`: Common commands

## License

MIT 