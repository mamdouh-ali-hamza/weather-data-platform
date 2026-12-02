# Weather Data Platform

An end-to-end data engineering project that collects weather
data from public weather APIs, loads it into a data warehouse,
and transforms it into analytical datasets.

## Architecture

- Python: Data extraction and processing
- dlt: Data ingestion
- Open-Meteo: Weather data source
- DuckDB: Local development destination
- Snowflake: Cloud data warehouse
- dbt: Data transformation
- Dagster: Pipeline orchestration

## Project Structure

```text
src/
  weather_platform/
    config/
    pipelines/

tests/
data/