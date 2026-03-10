"""
example_gcs_dag.py
-------------------
DAG de exemplo que demonstra integração com o Google Cloud Storage.

Fluxo:
  1. Gera um dataframe simples com dados de exemplo
  2. Salva como Parquet num bucket GCS
  3. Valida que o arquivo foi criado com sucesso
"""

from __future__ import annotations

import io
import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook

# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------
GCS_BUCKET = os.environ.get("GCS_BUCKET_NAME", "your-bucket-name-here")
GCS_PREFIX = "airflow/example"
GCP_CONN_ID = "google_cloud_default"

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# ---------------------------------------------------------------------------
# Funções das Tasks
# ---------------------------------------------------------------------------
def generate_data(**context) -> None:
    """Gera dados de exemplo e empurra para o XCom."""
    execution_date = context["ds"]
    logger.info(f"Gerando dados para a data: {execution_date}")

    data = {
        "date": [execution_date] * 5,
        "produto": ["Produto A", "Produto B", "Produto C", "Produto D", "Produto E"],
        "vendas": [120, 230, 95, 310, 175],
        "regiao": ["Norte", "Sul", "Leste", "Oeste", "Centro"],
    }
    df = pd.DataFrame(data)

    # Converte para bytes e empurra via XCom
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    context["task_instance"].xcom_push(key="parquet_data", value=buffer.getvalue())
    logger.info(f"Dados gerados: {len(df)} linhas")


def upload_to_gcs(**context) -> None:
    """Faz upload do Parquet gerado para o bucket GCS."""
    execution_date = context["ds"]
    parquet_bytes = context["task_instance"].xcom_pull(task_ids="generate_data", key="parquet_data")

    object_name = f"{GCS_PREFIX}/date={execution_date}/vendas.parquet"

    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    hook.upload(
        bucket_name=GCS_BUCKET,
        object_name=object_name,
        data=parquet_bytes,
        mime_type="application/octet-stream",
    )
    logger.info(f"Arquivo enviado para gs://{GCS_BUCKET}/{object_name}")
    context["task_instance"].xcom_push(key="gcs_object", value=object_name)


def validate_gcs_file(**context) -> None:
    """Valida que o arquivo foi criado corretamente no GCS."""
    object_name = context["task_instance"].xcom_pull(task_ids="upload_to_gcs", key="gcs_object")

    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    exists = hook.exists(bucket_name=GCS_BUCKET, object_name=object_name)

    if not exists:
        raise FileNotFoundError(f"Arquivo não encontrado no GCS: gs://{GCS_BUCKET}/{object_name}")

    logger.info(f"✅ Validação OK: gs://{GCS_BUCKET}/{object_name} existe!")


# ---------------------------------------------------------------------------
# Definição da DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="example_gcs_pipeline",
    description="Pipeline de exemplo: gera dados e salva no GCS",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["exemplo", "gcs", "parquet"],
) as dag:

    t1_generate = PythonOperator(
        task_id="generate_data",
        python_callable=generate_data,
    )

    t2_upload = PythonOperator(
        task_id="upload_to_gcs",
        python_callable=upload_to_gcs,
    )

    t3_validate = PythonOperator(
        task_id="validate_gcs_file",
        python_callable=validate_gcs_file,
    )

    t1_generate >> t2_upload >> t3_validate
