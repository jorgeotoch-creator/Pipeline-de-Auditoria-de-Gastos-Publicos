"""DAG mínima da Sprint 1: roda a extração Bronze sob demanda.
Na Sprint 3 ela ganha o agendamento diário e as tasks Silver/Gold."""
import os
from datetime import datetime

from airflow.decorators import dag, task


@dag(
    dag_id="bronze_extract_despesas",
    schedule=None,  # Sprint 3: "@daily"
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["bronze"],
)
def bronze_extract_despesas():
    @task(retries=1)
    def extract(ds=None):
        from pathlib import Path

        from bronze.extract import extract_pages

        # Atenção: confirme no Swagger da API os parâmetros obrigatórios do endpoint.
        day = datetime.strptime(ds, "%Y-%m-%d").strftime("%d/%m/%Y")
        out_dir = Path(os.environ["BRONZE_DIR"]) / "despesas_documentos" / ds
        return extract_pages(
            "/despesas/documentos",
            {"dataEmissao": day, "fase": 1},
            out_dir,
            max_pages=int(os.getenv("BRONZE_MAX_PAGES", "5")),
            failure_rate=float(os.getenv("SIMULATE_FAILURE_RATE", "0")),
        )

    extract()


bronze_extract_despesas()
