from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import pandas as pd
from sqlalchemy import create_engine

# ---------------- EXTRACT ---------------- #

def extract_weather_data():

    API_KEY = "2b4641e296dd9a83013d9accc7692d40"

    city = "Bangalore"

    url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}"

    response = requests.get(url)

    data = response.json()

    return data

# ---------------- TRANSFORM ---------------- #

def transform_weather_data(ti):

    data = ti.xcom_pull(task_ids='extract_data')

    transformed_data = {
        "city": data["name"],
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "pressure": data["main"]["pressure"]
    }

    df = pd.DataFrame([transformed_data])

    df.to_csv("/tmp/weather_data.csv", index=False)

# ---------------- LOAD ---------------- #

def load_weather_data():

    df = pd.read_csv("/tmp/weather_data.csv")

    engine = create_engine(
        "postgresql+psycopg2://postgres:postgres@postgres:5432/postgres"
    )

    df.to_sql(
        "weather_data",
        engine,
        if_exists="append",
        index=False
    )

# ---------------- DAG ---------------- #

with DAG(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2025,1,1),
    schedule="@daily",
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract_weather_data
    )

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_weather_data
    )

    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load_weather_data
    )

    extract_task >> transform_task >> load_task