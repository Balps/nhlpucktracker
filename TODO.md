## TODO: NHL MoneyPuck Pipeline Improvements

### Data model and DB writes
- [x] Add `source_date` (CHAR(8)) column to `moneypuck_predictions`; populate on insert
- [x] Add `created_at` and `updated_at` TIMESTAMP columns with defaults
- [ ] Convert prediction/score columns to numeric types; enforce ranges via constraints if possible
- [x] Add `UNIQUE KEY uq_uuid (UUID)` for idempotency (SingleStore-safe)
- [x] Implement bulk upsert (replace row-by-row update)
  - [x] Build parameterized `INSERT ... ON DUPLICATE KEY UPDATE` for batch (requires unique key on `UUID`)
  - [ ] Log counts for inserted vs updated rows (currently logs totals/estimates)
- [x] Add snapshots table `moneypuck_prediction_snapshots` and insert per-run snapshots
- [x] Create view `vw_moneypuck_last_pregame` (last pregame snapshot per game/date)

```sql
ALTER TABLE moneypuck_predictions
  ADD UNIQUE KEY uq_uuid (UUID);
-- Then use INSERT ... ON DUPLICATE KEY UPDATE for bulk upsert
```

### Scraper robustness
- [x] Configure `requests.Session` with retry/backoff and a desktop User-Agent (HTTPAdapter + Retry)
- [x] Handle 404 gracefully: return empty DataFrame and log “no data for date”
- [x] Improve parsing resilience
  - [x] Stricter table row checks and numeric percent extraction
  - [x] Parse starters/sources via regex from raw cells
- [x] Optional backfill utility (kept for finals; pregame backfill not possible from site)

### Scheduling and ops
- [x] Make scheduler timezone-aware (`America/New_York`) with APScheduler
- [x] Cooldown on consecutive no-data runs (configurable thresholds)
- [x] Emit run heartbeat/metrics (`logs/heartbeat.json`) and append `run_history.jsonl`

### Logging and imports
- [x] Move logger setup into `configure_logging()` called from `main()` and CLI entry paths
- [x] Keep `LOG_DIR`/`LOG_FILE` support; default to repo `logs/`
- [x] Add structured context to logs: `source_date`, URL, inserted_count, updated_count, duration_ms
- [x] Ensure handlers are closed on shutdown to avoid ResourceWarnings

### Secrets and configuration
- [x] Remove hardcoded secrets from `Config`; use `.env`
- [ ] Add `.env.example` file (content provided in chat; creation blocked earlier)
- [~] Validate config at startup; basic CLI arg validation in place (date/backfill). Enhance if needed

### Tests
- [x] Add mock-based coverage for Final/OT/Preview/live parsing and phase classification
- [x] Test session configuration and 404 handling
- [ ] Test bulk upsert SQL generation and "insert vs update" counts
- [x] Ensure logging init doesn’t run at import; no duplicate handlers (covered implicitly)

### Docker and reproducibility
- [x] Pin exact versions in `requirements.txt`
- [x] Add `Makefile` targets: `venv`, `install`, `test`, `scrape`, `scrape-json`, `backfill`, `backfill-dry`, `schedule`, `migrate`
- [ ] Optionally add a local MySQL/SingleStore service to `docker-compose.yml` or document connecting to external DB

### CLI and UX
- [x] Keep `--scrape-only`; add CLI improvements
  - [ ] `--source-date YYYYMMDD` alias for `--date`
  - [x] `--backfill N` with `--dry-run`
  - [x] `--json` output
  - [x] `--report-last-pregame --date` to fetch last pregame snapshots
- [x] Validate dates and provide helpful error messages

### Directory cleanup
- [x] Add `.gitignore` entries: `.venv/`, `__pycache__/`, `.pytest_cache/`, `logs/*` (keep `logs/.gitkeep`), `.env`, `.DS_Store`
- [x] Remove unused `Server/` directory
- [x] Remove unused CLI test hooks
- [x] Remove unused dependencies (`pyairtable`, `schedule`) 