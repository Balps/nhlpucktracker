SHELL := /bin/bash

.PHONY: venv install test scrape backfill schedule migrate lint

venv:
	python3 -m venv .venv --without-pip && source .venv/bin/activate && curl -sS https://bootstrap.pypa.io/get-pip.py -o get-pip.py && python get-pip.py

install:
	source .venv/bin/activate && pip install -r requirements.txt

test:
	source .venv/bin/activate && python -m unittest test_nhl_moneypuck_pipeline.py -v

scrape:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --scrape-only --date $(DATE)

scrape-json:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --scrape-only --date $(DATE) --json

backfill:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --backfill $(N)

backfill-dry:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --backfill $(N) --dry-run

schedule:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --schedule

migrate:
	source .venv/bin/activate && python nhl_moneypuck_pipeline_v2.py --migrate-db 