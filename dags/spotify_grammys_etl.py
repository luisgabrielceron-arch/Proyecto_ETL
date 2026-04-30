from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from scripts.etl_tasks import (
    extract_grammys_to_transformed,
    extract_spotify_to_transformed,
    generate_dashboard_evidence,
    load_grammys_csv_to_source,
    load_merged_to_dw,
    transform_merge_to_csv,
    upload_merged_to_gdrive,
    validate_grammys,
    validate_merged,
    validate_spotify,
)

with DAG(
    dag_id="spotify_grammys_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["portfolio", "etl", "spotify", "grammys", "dw"],
) as dag:
    extract_spotify = PythonOperator(
        task_id="extract_spotify",
        python_callable=extract_spotify_to_transformed,
    )

    load_grammys = PythonOperator(
        task_id="load_grammys",
        python_callable=load_grammys_csv_to_source,
    )

    extract_grammys = PythonOperator(
        task_id="extract_grammys",
        python_callable=extract_grammys_to_transformed,
    )

    transform_merge = PythonOperator(
        task_id="transform_merge",
        python_callable=transform_merge_to_csv,
    )

    validate_spotify_task = PythonOperator(
        task_id="validate_spotify",
        python_callable=validate_spotify,
    )

    validate_grammys_task = PythonOperator(
        task_id="validate_grammys",
        python_callable=validate_grammys,
    )

    validate_merged_task = PythonOperator(
        task_id="validate_merged",
        python_callable=validate_merged,
    )

    load_dw = PythonOperator(
        task_id="load_dw",
        python_callable=load_merged_to_dw,
    )

    upload_gdrive = PythonOperator(
        task_id="upload_gdrive",
        python_callable=upload_merged_to_gdrive,
    )

    generate_evidence = PythonOperator(
        task_id="generate_evidence",
        python_callable=generate_dashboard_evidence,
    )

    extract_spotify >> validate_spotify_task >> transform_merge
    load_grammys >> extract_grammys >> validate_grammys_task >> transform_merge
    transform_merge >> validate_merged_task >> [load_dw, upload_gdrive]
    load_dw >> generate_evidence
