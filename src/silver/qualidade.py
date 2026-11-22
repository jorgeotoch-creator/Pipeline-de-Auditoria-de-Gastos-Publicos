"""Portão de qualidade (Great Expectations) da camada Silver (RF03).

A MESMA lista de regras vale para o diagnóstico (quantas violações existem no dado
bruto) e para o portão (o que segue para a Gold precisa passar em 100%).
"""
from __future__ import annotations

import logging

import pandas as pd

log = logging.getLogger("silver.qualidade")

# Códigos de favorecido que significam "não identificado"
REGEX_SIGILOSO = r"(?i)^\s*(sigiloso|-)\s*$"


class QualidadeError(Exception):
    """O dado não passou no portão de qualidade."""


def construir_suite():
    import great_expectations.expectations as gxe

    suite = [
        gxe.ExpectColumnValuesToNotBeNull(column="documento"),
        gxe.ExpectColumnValuesToNotBeNull(column="fase"),
        gxe.ExpectColumnValuesToNotBeNull(column="data"),
        gxe.ExpectColumnValuesToNotBeNull(column="codigo_ug"),
        gxe.ExpectColumnValuesToNotBeNull(column="valor"),
        gxe.ExpectColumnValuesToBeBetween(column="valor", min_value=0),  # estornos/negativos
        gxe.ExpectColumnValuesToNotBeNull(column="codigo_favorecido"),   # favorecido nulo
        gxe.ExpectColumnValuesToNotMatchRegex(column="codigo_favorecido", regex=REGEX_SIGILOSO),
    ]
    return suite


def avaliar(df: pd.DataFrame) -> list[dict]:
    """Roda a suíte no DataFrame e devolve um resumo por expectativa."""
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    batch = (
        context.data_sources.add_pandas("silver")
        .add_dataframe_asset("despesas")
        .add_batch_definition_whole_dataframe("lote")
        .get_batch(batch_parameters={"dataframe": df})
    )
    resumo = []
    for exp in construir_suite():
        r = batch.validate(exp)
        res = r.result or {}
        resumo.append({
            "expectativa": exp.expectation_type,
            "coluna": exp.column,
            "sucesso": bool(r.success),
            "violacoes": res.get("unexpected_count"),
            "total": res.get("element_count"),
        })
    return resumo


def registrar(resumo: list[dict], titulo: str) -> None:
    log.info("== Great Expectations: %s ==", titulo)
    for r in resumo:
        status = "OK  " if r["sucesso"] else "FALHA"
        log.info("%s %-45s coluna=%-18s violações=%s/%s",
                 status, r["expectativa"], r["coluna"], r["violacoes"], r["total"])


def portao(df: pd.DataFrame) -> list[dict]:
    """Exige 100% de aprovação. Levanta QualidadeError se algo falhar."""
    resumo = avaliar(df)
    registrar(resumo, "portão antes da Silver/Gold")
    falhas = [r for r in resumo if not r["sucesso"]]
    if falhas:
        raise QualidadeError(f"{len(falhas)} expectativa(s) falharam: {falhas}")
    return resumo
