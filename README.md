# DataWarehouse226 – Airflow + Snowflake

## What this repo contains
- `dags/hw_snowflake.py`: ETL DAG 
- `docker-compose.yaml`: run Airflow locally with Docker

## How to run
1) `docker compose up -d`
2) Airflow UI → add Connection `snowflake_conn`
3) Airflow UI → add Variables: `vantag_api_key`, `snowflake_database`, `snowflake_schema`, `snowflake_table`, `SYMBOL`
4) Trigger DAG `hw5_alpha_to_snowflake_etl`