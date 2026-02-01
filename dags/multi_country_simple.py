from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
#from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta
import sys
import os
import subprocess

# Add config and scripts to Python path
sys.path.insert(0, '/opt/airflow/config')
sys.path.insert(0, '/opt/airflow/scripts')

from countries_config import get_enabled_countries
from index_to_elasticsearch import index_to_elasticsearch

# Default arguments
default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=10),
}

# DAG definition
dag = DAG(
    'weather_electricity_multi_country',
    default_args=default_args,
    description='Multi-Country Pipeline (Simplified)',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['weather', 'electricity', 'multi-country'],
    max_active_tasks=2,
    max_active_runs=1,
)

def ingest_weather_for_country(country_config):
    """Ingest weather data for a specific country"""
    import requests
    import json
    from datetime import datetime, timedelta
    from pathlib import Path
    
    lat = country_config['latitude']
    lon = country_config['longitude']
    city = country_config['city']
    country_name = country_config['name']
    
    end_date = datetime.now()
    start_date = end_date - timedelta(days=30)
    
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        'latitude': lat,
        'longitude': lon,
        'start_date': start_date.strftime('%Y-%m-%d'),
        'end_date': end_date.strftime('%Y-%m-%d'),
        'hourly': ['temperature_2m', 'relative_humidity_2m', 'wind_speed_10m', 'precipitation', 'cloud_cover'],
        'timezone': country_config['timezone']
    }
    
    print(f"Fetching weather for {city}, {country_name}")
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    
    data['metadata'] = {
        'country': country_name,
        'city': city,
        'country_code': country_config['code']
    }
    
    bronze_path = Path(f'/opt/airflow/datalake/bronze/weather/{country_config["code"]}')
    bronze_path.mkdir(parents=True, exist_ok=True)
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_file = bronze_path / f'weather_data_{timestamp}.json'
    
    with open(output_file, 'w') as f:
        json.dump(data, f, indent=2)
    
    print(f"✓ Weather data saved: {output_file}")
    return str(output_file)

def ingest_electricity_for_country(country_config):
    """Ingest electricity data for a specific country"""
    from entsoe import EntsoePandasClient
    import pandas as pd
    import json
    from datetime import datetime
    from pathlib import Path
    
    api_key = os.getenv('ENTSOE_API_KEY')
    country_code = country_config['code']
    country_name = country_config['name']
    
    client = EntsoePandasClient(api_key=api_key)
    
    end_date = pd.Timestamp.now(tz=country_config['timezone'])
    start_date = end_date - pd.Timedelta(days=30)
    
    print(f"Fetching electricity for {country_name}")
    
    load_data = client.query_load(
        country_code=country_code,
        start=start_date,
        end=end_date
    )
    
    if isinstance(load_data, pd.Series):
        df = load_data.to_frame(name='actual_load_mw')
        df.index.name = 'timestamp'
        df.reset_index(inplace=True)
    else:
        df = load_data.copy()
        if df.index.name is None:
            df.index.name = 'timestamp'
        df.reset_index(inplace=True)
        if len(df.columns) == 2:
            df.columns = ['timestamp', 'actual_load_mw']
    
    df['timestamp'] = df['timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S%z')
    
    bronze_path = Path(f'/opt/airflow/datalake/bronze/electricity/{country_code}')
    bronze_path.mkdir(parents=True, exist_ok=True)
    
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_file = bronze_path / f'electricity_data_{timestamp}.json'
    
    data_dict = {
        'metadata': {
            'country': country_name,
            'country_code': country_code,
            'start_date': start_date.strftime('%Y-%m-%d'),
            'end_date': end_date.strftime('%Y-%m-%d'),
            'timezone': country_config['timezone'],
            'unit': 'MW',
            'total_records': len(df)
        },
        'data': df.to_dict(orient='records')
    }
    
    with open(output_file, 'w') as f:
        json.dump(data_dict, f, indent=2)
    
    print(f"✓ Electricity data saved: {output_file}")
    return str(output_file)

# def run_spark_job(job_name, country_code):
#     """Execute Spark job via docker exec"""
#     print(f"Running {job_name} for {country_code}...")
    
#     try:
#         # result = subprocess.run(
#         ##     ['docker', 'exec', 'weather-electricity-pipeline-spark-master-1',
#         ##      'spark-submit', '--master', 'local[*]',
#         ##      f'/opt/spark_jobs/{job_name}.py', country_code],
#         #     ['spark-submit', '--master', 'local[2]', '/opt/spark_jobs/format_weather.py', country_code],
#         #     capture_output=True,
#         #     text=True,
#         #     timeout=300
#         # )
#         #use spark submit operator
#         result = SparkSubmitOperator(
#             task_id=f'spark_submit_{job_name}_{country_code}',
#             application=f'/opt/spark_jobs/{job_name}.py',
#             master='local[2]',
#             dag=dag
#         )

#         print(result.stdout)
#         if result.returncode != 0:
#             print("STDERR:", result.stderr)
#             raise Exception(f"Spark job {job_name} failed")
#     except FileNotFoundError:
#         print("Docker CLI not available")
#         raise
    
#     return f"{job_name} completed for {country_code}"

# Get enabled countries
enabled_countries = get_enabled_countries()

# Create tasks dynamically for each country
all_tasks = []

for country in enabled_countries:
    cc = country['code']
    
    # Create tasks for this country
    ingest_w = PythonOperator(
        task_id=f'ingest_weather_{cc}',
        python_callable=ingest_weather_for_country,
        op_kwargs={'country_config': country},
        dag=dag,
    )
    
    ingest_e = PythonOperator(
        task_id=f'ingest_electricity_{cc}',
        python_callable=ingest_electricity_for_country,
        op_kwargs={'country_config': country},
        dag=dag,
    )
    
    # format_w = PythonOperator(
    #     task_id=f'format_weather_{cc}',
    #     python_callable=run_spark_job,
    #     op_kwargs={'job_name': 'format_weather', 'country_code': cc},
    #     dag=dag,
    # )
    
    # format_w = SparkSubmitOperator(
    #     task_id=f'format_weather_{cc}',
    #     application='/opt/spark_jobs/format_weather.py',
    #     application_args=[cc],
    #     master='local[2]',
    #     conn_id='spark_default',
    #     pool='spark_pool',
    #     dag=dag,
    # )

    # format_w = BashOperator(
    #     task_id=f'format_weather_{cc}',
    #     bash_command=f'/opt/spark/bin/spark-submit /opt/spark_jobs/format_weather.py {cc}',
    #     dag=dag,
    # )

    format_w = BashOperator(
        task_id=f'format_weather_{cc}',
        bash_command=(
            'docker exec weather-electricity-pipeline-spark-master-1 '
            'spark-submit /opt/spark_jobs/format_weather_multi.py {{ params.cc }}'
        ),
        params={'cc': cc},
        dag=dag,
    )



    format_e = BashOperator(
        task_id=f'format_electricity_{cc}',
        bash_command=(
            'docker exec weather-electricity-pipeline-spark-master-1 '
            'spark-submit /opt/spark_jobs/format_electricity.py {{ params.cc }}'
        ),
        params={'cc': cc},
        dag=dag,
    )
   

    combine = BashOperator(
        task_id=f'combine_data_{cc}',
        bash_command=(
            'docker exec weather-electricity-pipeline-spark-master-1 '
            'spark-submit /opt/spark_jobs/combine_data_multi.py {{ params.cc }}'
        ),
        params={'cc': cc},
        dag=dag,
    )


    
    # Set dependencies for this country
    ingest_w >> format_w >> combine
    ingest_e >> format_e >> combine
    
    # Track final task for this country
    all_tasks.append(combine)

# Final indexing task
index_all = PythonOperator(
    task_id='index_all_to_elasticsearch',
    python_callable=index_to_elasticsearch,
    dag=dag,
)

# All country processing must complete before indexing
for task in all_tasks:
    task >> index_all