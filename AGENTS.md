# AGENTS.md

## Cursor Cloud specific instructions

### Project overview

This is a **snow-dbt-airflow** ELT pipeline with 3 components:

| Component | Directory | Purpose |
|-----------|-----------|---------|
| **py_snow** | `py_snow/` | Python data ingestion script (`connect.py`) that loads AdventureWorks CSVs from GitHub into Snowflake |
| **dbt** | `dbt/` | dbt transformation project (`adv` profile) with staging/intermediate/marts layers targeting Snowflake |
| **airflow** | `airflow/` | Astronomer Airflow DAG orchestrating the full pipeline (Docker-based, optional for local dev) |

### Python environments

- Both `py_snow/my_env` and `dbt/venv` are Python 3.11 virtual environments.
- The venvs committed to the repo have broken symlinks (point to original developer's machine). The update script recreates them.
- **py_snow**: `source py_snow/my_env/bin/activate` — packages: `snowflake-connector-python`, `pandas`, `python-dotenv`
- **dbt**: `source dbt/venv/bin/activate` — packages installed from `dbt/requirements.txt`

### dbt

- Profile name: `adv` — configured in `~/.dbt/profiles.yml` (not in repo).
- The update script creates a placeholder `profiles.yml` using env vars (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`).
- **Validation without Snowflake credentials**: `cd dbt && source venv/bin/activate && dbt parse` parses all 17 models successfully without needing a live Snowflake connection.
- **With credentials**: `dbt debug` tests the connection; `dbt run` and `dbt test` require a live Snowflake account with the `AZDATABASE` database and `RAW` schema.

### Snowflake credentials

All pipeline components require these environment variables (or a `.env` file in `py_snow/`):
- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE_USER`
- `SNOWFLAKE_PASSWORD`
- `SNOWFLAKE_WAREHOUSE`
- `SNOWFLAKE_DATABASE`

### Linting / testing

- No linting tools (flake8, ruff, pylint) are configured in this repo.
- Use `dbt parse` (in `dbt/` with venv activated) to validate SQL models and references.
- Use `python3.11 -m py_compile <file>` to check Python syntax.
- `dbt test` runs 22 data tests but requires a live Snowflake connection.

### Airflow (optional)

- Requires Docker and the Astronomer Astro CLI.
- `docker-compose.override.yml` paths reference the original developer's machine and need updating for local use.
