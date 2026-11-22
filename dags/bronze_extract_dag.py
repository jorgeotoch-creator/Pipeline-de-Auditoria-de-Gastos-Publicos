"""DAG mínima da Sprint 1: roda a extração Bronze sob demanda.
Na Sprint 3 ela ganha o agendamento diário e as tasks Silver/Gold.

Para escolher outra data ou gestão: Trigger DAG w/ config (botão ▶ → "Trigger DAG w/ config")."""
import os
from datetime import datetime

from airflow.decorators import dag, task
from airflow.models.param import Param


@dag(
    dag_id="bronze_extract_despesas",
    schedule=None,  # Sprint 3: "@daily"
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["bronze"],
    params={
        # A API exige: data + fase + (unidadeGestora OU gestao)
        "data_emissao": Param("04/11/2026", type="string", description="dd/mm/aaaa (dia útil)"),
        "gestao": Param("00001", type="string", description="código da gestão"),
        "max_pages": Param(5, type="integer"),
    },
)
def bronze_extract_despesas():
    @task(retries=1)
    def extract(params=None):
        from pathlib import Path

        from bronze.extract import extract_pages

        day = params["data_emissao"]
        partition = datetime.strptime(day, "%d/%m/%Y").strftime("%Y-%m-%d")
        out_dir = Path(os.environ["BRONZE_DIR"]) / "despesas_documentos" / partition
        return extract_pages(
            "/despesas/documentos",
            {"dataEmissao": day, "fase": 1, "gestao": params["gestao"]},
            out_dir,
            max_pages=int(params["max_pages"]),
            failure_rate=float(os.getenv("SIMULATE_FAILURE_RATE", "0")),
        )

    extract()


bronze_extract_despesas()
