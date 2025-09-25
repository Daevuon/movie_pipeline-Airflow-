import os
import pandas as pd
from sqlalchemy import create_engine
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv(dotenv_path="/opt/airflow/.env")

# ---------- Functions ----------
def extract(**context):
    path = "/opt/airflow/data/netflix_titles.csv"  # mounted inside container
    df = pd.read_csv(path, encoding="utf-8")
    # Push dataframe to XCom as JSON (simplify)
    context['ti'].xcom_push(key="raw_data", value=df.to_json())
    return "Extracted CSV"

def preprocessing(**context):
    import json
    # Get raw dataframe from XCom
    raw_data = context['ti'].xcom_pull(key="raw_data", task_ids="extract_task")
    df = pd.read_json(raw_data)

    clean_df = df.dropna(subset=['title'])
    cols_to_fill = ["director","title","cast","country","rating","duration","listed_in","description"]
    clean_df[cols_to_fill] = clean_df[cols_to_fill].fillna("Unknown")
    clean_df[cols_to_fill] = clean_df[cols_to_fill].astype(str).apply(lambda x: x.str.strip())
    clean_df["release_year"] = clean_df["release_year"].fillna(0).astype(int)
    clean_df["date_added"] = pd.to_datetime(clean_df["date_added"], format="%B %d, %Y", errors="coerce")

    mask = clean_df["rating"].str.contains(r"(?:min|Season)", na=False)
    clean_df.loc[mask, "duration"] = clean_df.loc[mask, "rating"]
    clean_df.loc[mask, "rating"] = "Unknown"

    clean_df["duration_value"] = pd.to_numeric(clean_df["duration"].str.extract(r'(\d+)')[0])
    clean_df["runtime_type"] = clean_df["duration"].str.extract(r'([a-zA-Z]+)')[0]
    clean_df["runtime_type"] = clean_df["runtime_type"].str.replace("Seasons", "Season", regex=False)

    def rating_group(x):
        if x in ["TV-Y", "TV-Y7", "TV-G", "G", "TV-Y7-FV"]:
            return "Kids"
        elif x in ["PG", "PG-13", "TV-14", "TV-PG"]:
            return "Teens"
        elif x in ["R", "TV-MA", "NC-17"]:
            return "Adults"
        return "Unknown"

    clean_df["audience_group"] = clean_df["rating"].apply(rating_group)

    context['ti'].xcom_push(key="transformed_data", value=clean_df.to_json())
    return "Transformed Data"

def load(**context):
    transformed = context['ti'].xcom_pull(key="transformed_data", task_ids="preprocess_task")
    df = pd.read_json(transformed)

    DB_PATH = os.getenv("DATABASE_URL") or "postgresql://myuser:mypassword@postgres_db:5432/netflix_db"
    engine = create_engine(DB_PATH)
    df.to_sql("netflix_movies", engine, if_exists="replace", index=False)
    return "Upsert Successful"

# ---------- DAG Definition ----------
with DAG(
    dag_id="netflix_etl_pipeline",
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["etl", "netflix"]
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
        provide_context=True,
    )

    preprocess_task = PythonOperator(
        task_id="preprocess_task",
        python_callable=preprocessing,
        provide_context=True,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load,
        provide_context=True,
    )

    # Set task order
    extract_task >> preprocess_task >> load_task
