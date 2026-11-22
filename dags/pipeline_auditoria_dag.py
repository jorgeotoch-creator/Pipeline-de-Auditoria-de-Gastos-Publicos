"""DAG da Sprint 3: Bronze -> Silver -> Gold, todos os dias às 05h (horário de Fortaleza).

- Cada camada é uma task: se algo falhar, o grafo mostra qual foi (RNF04).
- Dia sem documentos (fim de semana, feriado): as camadas seguintes ficam "skipped", não "failed".
- Para rodar à mão: ▶ -> "Trigger DAG w/ config".
"""
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

BRONZE_SUBDIR = "despesas_documentos"


def _bronze_dir() -> Path:
    return Path(os.environ["BRONZE_DIR"]) / BRONZE_SUBDIR


def _data_alvo(params: dict, ds: str) -> tuple[str, str]:
    """Data dos documentos: a informada à mão (dd/mm/aaaa) ou a data lógica da execução."""
    manual = (params.get("data_emissao") or "").strip()
    dia = datetime.strptime(manual, "%d/%m/%Y") if manual else datetime.strptime(ds, "%Y-%m-%d")
    return dia.strftime("%d/%m/%Y"), dia.strftime("%Y-%m-%d")


@dag(
    dag_id="pipeline_auditoria_gastos",
    description="Portal da Transparência -> Bronze (JSON) -> Silver (Great Expectations) -> Gold (Star Schema)",
    schedule="0 5 * * *",
    start_date=pendulum.datetime(2026, 11, 16, tz="America/Fortaleza"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
    },
    params={
        "data_emissao": Param(None, type=["null", "string"], description="dd/mm/aaaa. Vazio = dia da execução"),
        "gestao": Param("00001", type="string", description="código da gestão (a API exige gestão ou unidade gestora)"),
        "fase": Param(1, type="integer", description="1 empenho, 2 liquidação, 3 pagamento"),
        "max_pages": Param(200, type="integer", description="teto de páginas por execução"),
        "request_interval": Param(0.7, type="number", description="segundos entre páginas (respeita o limite da API)"),
        "max_quarentena": Param(30.0, type="number", description="% máximo de linhas reprovadas antes de parar o fluxo"),
        "particao_existente": Param(None, type=["null", "string"], description="EXPERIMENTO: usa esta pasta da Bronze e não chama a API"),
    },
    tags=["auditoria", "bronze", "silver", "gold"],
)
def pipeline_auditoria_gastos():
    @task
    def extrair_bronze(ds=None, params=None):
        from bronze.extract import extract_pages

        existente = (params.get("particao_existente") or "").strip()
        if existente:  # experimento: reaproveita uma pasta já existente (ex.: dados corrompidos)
            arquivos = sorted((_bronze_dir() / existente).glob("page_*.json"))
            registros = sum(len(json.loads(a.read_text(encoding="utf-8"))) for a in arquivos)
            return {"partition": existente, "pages": len(arquivos), "records": registros, "origem": "bronze existente"}

        dia, particao = _data_alvo(params, ds)
        manifesto = extract_pages(
            "/despesas/documentos",
            {"dataEmissao": dia, "fase": params["fase"], "gestao": params["gestao"]},
            _bronze_dir() / particao,
            max_pages=int(params["max_pages"]),
            request_interval=float(params["request_interval"]),
            failure_rate=float(os.getenv("SIMULATE_FAILURE_RATE", "0")),
        )
        return {"partition": particao, "pages": manifesto["pages"], "records": manifesto["records"], "origem": "api"}

    @task.short_circuit
    def ha_dados(manifesto: dict) -> bool:
        return manifesto["records"] > 0

    @task
    def transformar_silver(manifesto: dict, params=None):
        from airflow.exceptions import AirflowFailException

        from common.db import get_engine
        from silver.qualidade import QualidadeError
        from silver.transform import executar

        try:
            return executar(
                _bronze_dir() / manifesto["partition"],
                manifesto["partition"],
                get_engine(),
                float(params["max_quarentena"]),
            )
        except (QualidadeError, RuntimeError) as exc:
            # Dado ruim não se resolve tentando de novo: falha na hora, sem retries.
            raise AirflowFailException(str(exc)) from exc

    @task
    def carregar_gold():
        from gold.load import main

        main()

    manifesto = extrair_bronze()
    ha_dados(manifesto) >> transformar_silver(manifesto) >> carregar_gold()


pipeline_auditoria_gastos()
