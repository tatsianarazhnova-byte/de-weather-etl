from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import psycopg2
from psycopg2.extras import execute_values

default_args = {
    'owner': 'tatsiana',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'weather_historical_etl',
    default_args=default_args,
    description='ETL исторической погоды за 7 дней в Минске',
    schedule='@daily',
    start_date=datetime(2026, 3, 1),
    catchup=False,
)

def extract_weather():
    """Тянем погоду за последние 7 дней из Open-Meteo"""
    end_date = datetime.now().strftime('%Y-%m-%d')
    start_date = (datetime.now() - timedelta(days=7)).strftime('%Y-%m-%d')

    url = (
        f"https://archive-api.open-meteo.com/v1/archive?"
        f"latitude=53.9022&longitude=27.5618&"
        f"start_date={start_date}&end_date={end_date}&"
        f"daily=temperature_2m_max,temperature_2m_min,temperature_2m_mean"
    )
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    return data['daily']

def load_to_postgres(**context):
    """Загружаем данные в Postgres"""
    daily_data = context['task_instance'].xcom_pull(task_ids='extract_weather')

    conn = psycopg2.connect(
        dbname="airflow",
        user="airflow",
        password="airflow",
        host="postgres",
        port=5432
    )
    cur = conn.cursor()

    # Создаём таблицу, если нет
    cur.execute("""
        CREATE TABLE IF NOT EXISTS weather_daily (
            date DATE PRIMARY KEY,
            temp_max FLOAT,
            temp_min FLOAT,
            temp_mean FLOAT
        )
    """)

    # Подготавливаем данные
    records = []
    for i in range(len(daily_data['time'])):
        records.append((
            daily_data['time'][i],
            daily_data['temperature_2m_max'][i],
            daily_data['temperature_2m_min'][i],
            daily_data['temperature_2m_mean'][i]
        ))

    # Загружаем (upsert)
    execute_values(cur, """
        INSERT INTO weather_daily (date, temp_max, temp_min, temp_mean)
        VALUES %s
        ON CONFLICT (date) DO UPDATE SET
            temp_max = EXCLUDED.temp_max,
            temp_min = EXCLUDED.temp_min,
            temp_mean = EXCLUDED.temp_mean
    """, records)

    conn.commit()
    cur.close()
    conn.close()
    print(f"Загружено {len(records)} записей")

extract_task = PythonOperator(
    task_id='extract_weather',
    python_callable=extract_weather,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_to_postgres',
    python_callable=load_to_postgres,
    provide_context=True,
    dag=dag,
)

extract_task >> load_task
