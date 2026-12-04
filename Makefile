.PHONY: setup ingest transform run demo dagster dashboard docs test lint clean

setup:      ## install dependencies
	uv sync

ingest:     ## pull real USGS data into the raw layer
	uv run ww-water ingest

transform:  ## build dbt models, snapshot, and tests
	cd transform && uv run dbt build --profiles-dir .

run: ingest transform  ## full pipeline against the real API

demo:       ## full pipeline on SYNTHETIC data (no network needed)
	uv run ww-water ingest --fake
	cd transform && uv run dbt build --profiles-dir .

dagster:    ## Dagster UI at http://localhost:3000
	uv run dagster dev

dashboard:  ## Streamlit dashboard at http://localhost:8501
	uv run streamlit run dashboard/app.py

docs:       ## dbt docs + lineage at http://localhost:8080
	cd transform && uv run dbt docs generate --profiles-dir . && uv run dbt docs serve --profiles-dir .

test:
	uv run pytest -q

lint:
	uv run ruff check .

clean:      ## delete the local warehouse and landed files
	rm -rf data transform/target transform/logs
