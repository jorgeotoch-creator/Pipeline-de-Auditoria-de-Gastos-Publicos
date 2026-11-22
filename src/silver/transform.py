"""Camada Silver (RF02 + RF03):
Bronze (JSON) -> achatamento -> tipagem -> quarentena das linhas ruins -> portão GX -> PostgreSQL (schema silver)

Linhas que violam as regras NÃO são descartadas: vão para silver.despesas_quarentena
com o motivo, para poderem ser investigadas (hipóteses 2, 3 e 4 do projeto).
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

log = logging.getLogger("silver.transform")

COLUNAS = [
    "documento", "documento_resumido", "data", "fase", "especie",
    "codigo_favorecido", "nome_favorecido", "uf_favorecido", "valor",
    "codigo_ug", "ug", "codigo_orgao", "orgao", "codigo_orgao_superior", "orgao_superior",
    "funcao", "subfuncao", "programa", "acao", "categoria", "grupo", "elemento", "modalidade",
    "numero_processo", "plano_orcamentario", "observacao",
]
COLUNAS_TEXTO = [c for c in COLUNAS if c not in ("data", "valor")]
SIGILOSO = {"sigiloso", "-"}


# ---------- leitura e achatamento ----------
def camel_para_snake(nome: str) -> str:
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", nome).lower()


def ler_bronze(pasta: Path) -> pd.DataFrame:
    registros: list[dict] = []
    for arq in sorted(pasta.glob("page_*.json")):
        registros.extend(json.loads(arq.read_text(encoding="utf-8")))
    if not registros:
        return pd.DataFrame(columns=COLUNAS)
    df = pd.json_normalize(registros, sep="_")  # achata estruturas aninhadas, se houver
    df.columns = [camel_para_snake(c) for c in df.columns]
    return df


# ---------- tipagem ----------
def _texto(x):
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return None
    return str(x).strip() or None


def _valor(v):
    """'2.420,00' -> 2420.0 | '-1.000,50' -> -1000.5 | inválido -> None"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace("R$", "").replace(" ", "")
    if not s:
        return None
    negativo = s.startswith("-") or (s.startswith("(") and s.endswith(")"))
    s = s.strip("()-").replace(".", "").replace(",", ".")
    try:
        x = float(s)
    except ValueError:
        return None
    return -abs(x) if negativo else x


def tipar(df: pd.DataFrame) -> pd.DataFrame:
    df = df.reindex(columns=COLUNAS)  # colunas ausentes viram nulas; extras ficam só na Bronze
    for col in COLUNAS_TEXTO:
        df[col] = df[col].map(_texto)
    df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y", errors="coerce")
    df["valor"] = pd.to_numeric(df["valor"].map(_valor), errors="coerce")
    return df


# ---------- regras e quarentena ----------
def regras(df: pd.DataFrame) -> dict[str, pd.Series]:
    """motivo -> máscara das linhas que violam a regra (mesmas regras do portão GX)."""
    cod = df["codigo_favorecido"]
    return {
        "documento_ou_fase_ausente": df["documento"].isna() | df["fase"].isna(),
        "data_invalida": df["data"].isna(),
        "ug_ausente": df["codigo_ug"].isna(),
        "valor_invalido": df["valor"].isna(),
        "valor_negativo": df["valor"] < 0,
        "favorecido_ausente_ou_sigiloso": cod.isna() | cod.str.lower().isin(SIGILOSO),
    }


def particionar(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devolve (linhas aprovadas, linhas em quarentena com a coluna 'motivo')."""
    mascaras = pd.DataFrame(regras(df)).fillna(False).astype(bool)
    ruim = mascaras.any(axis=1)
    motivos = mascaras.apply(lambda r: ",".join(k for k, v in r.items() if v), axis=1)
    ok = df[~ruim].copy()
    quarentena = df[ruim].copy()
    quarentena["motivo"] = motivos[ruim]
    return ok, quarentena


# ---------- gravação ----------
def gravar(engine, ok: pd.DataFrame, quarentena: pd.DataFrame, lote: str) -> None:
    from sqlalchemy import Date, Numeric, inspect, text

    agora = datetime.now(timezone.utc)
    for frame in (ok, quarentena):
        frame["lote"] = lote
        frame["carregado_em"] = agora

    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE SCHEMA IF NOT EXISTS silver")

    for nome, frame in (("despesas_documentos", ok), ("despesas_quarentena", quarentena)):
        if inspect(engine).has_table(nome, schema="silver"):
            with engine.begin() as conn:  # reexecutar o mesmo lote não duplica
                conn.execute(text(f"DELETE FROM silver.{nome} WHERE lote = :lote"), {"lote": lote})
        frame.to_sql(
            nome, engine, schema="silver", if_exists="append", index=False,
            dtype={"valor": Numeric(18, 2), "data": Date()}, method="multi", chunksize=1000,
        )
        log.info("silver.%s: %d linhas gravadas (lote %s)", nome, len(frame), lote)


# ---------- orquestração do passo ----------
def executar(pasta: Path, lote: str, engine, max_quarentena_pct: float) -> dict:
    from silver import qualidade

    bruto = ler_bronze(pasta)
    if bruto.empty:
        raise RuntimeError(f"Nenhum registro em {pasta}. Rode a extração Bronze antes.")
    df = tipar(bruto)

    # Diagnóstico: o que a Great Expectations enxerga no dado ainda sem filtro
    qualidade.registrar(qualidade.avaliar(df), "diagnóstico do dado bruto tipado")

    ok, quarentena = particionar(df)
    pct = 100 * len(quarentena) / len(df)
    log.info("Aprovadas: %d | Quarentena: %d (%.1f%%)", len(ok), len(quarentena), pct)
    if pct > max_quarentena_pct:
        raise RuntimeError(
            f"{pct:.1f}% das linhas reprovadas (limite {max_quarentena_pct}%). "
            "Fluxo interrompido: o dado de origem parece corrompido."
        )

    if len(ok):
        qualidade.portao(ok)  # exige 100% de aprovação antes de seguir
    gravar(engine, ok, quarentena, lote)
    return {"lote": lote, "total": len(df), "aprovadas": len(ok), "quarentena": len(quarentena)}


def main() -> None:
    parser = argparse.ArgumentParser(description="Silver: Bronze -> tipagem -> qualidade -> PostgreSQL")
    parser.add_argument("--partition", required=True, help="pasta da Bronze, ex.: 2026-11-04")
    parser.add_argument("--bronze-subdir", default="despesas_documentos")
    parser.add_argument("--max-quarentena", type=float, default=30.0,
                        help="%% máximo de linhas reprovadas antes de interromper o fluxo")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from common.db import get_engine

    pasta = Path(os.getenv("BRONZE_DIR", "data/bronze")) / args.bronze_subdir / args.partition
    resultado = executar(pasta, args.partition, get_engine(), args.max_quarentena)
    log.info("Concluído: %s", resultado)


if __name__ == "__main__":
    main()
