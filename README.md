# DE Pet Project: Daily Weather Historical ETL Pipeline

ETL-пайплайн для исторических данных о погоде в Минске (Open-Meteo API) → 
PostgreSQL → Airflow.

## Стек
- Python (requests, psycopg2)
- PostgreSQL
- Apache Airflow (DAG)
- Docker Compose

## Как запустить

```bash
git clone https://github.com/tatsianarazhnova-byte/de-weather-etl.git
cd de-weather-etl
docker compose up -d
