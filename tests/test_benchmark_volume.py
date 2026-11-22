import re
from pathlib import Path

from experimentos.benchmark_volume import (
    PANDAS, formatar_valor_br, gerar_e_gravar, gerar_linhas, ler_json, para_json, reescrever_sql,
)
from silver.transform import _valor

GOLD = Path(__file__).resolve().parents[1] / "src" / "gold"


def test_valor_br_ida_e_volta():
    for v in [0.0, 0.05, 2420.0, 1234567.89, -1000.5]:
        assert _valor(formatar_valor_br(v)) == v


def test_linhas_sinteticas_sao_deterministicas_e_unicas():
    a, b = list(gerar_linhas(500)), list(gerar_linhas(500))
    assert a == b
    assert len({l["documento"] for l in a}) == 500


def test_json_sintetico_tem_o_formato_do_portal():
    r = para_json(next(gerar_linhas(1)))
    assert re.fullmatch(r"\d{2}/\d{2}/\d{4}", r["data"])
    assert "," in r["valor"] and "codigoFavorecido" in r and "orgaoSuperior" in r


def test_reescrita_do_sql_nao_toca_na_gold_nem_na_silver():
    for arquivo in ("ddl.sql", "load.sql"):
        texto = reescrever_sql((GOLD / arquivo).read_text(encoding="utf-8"))
        assert "gold" not in texto and "silver." not in texto
    assert "bench.stg_despesas" in reescrever_sql((GOLD / "load.sql").read_text(encoding="utf-8"))


def test_lado_json_le_converte_e_consulta(tmp_path):
    pasta = tmp_path / "json"
    paginas = gerar_e_gravar(1000, pasta)
    assert paginas == 1
    df, _ = ler_json(pasta)
    assert len(df) == 1000
    esperado = sum(l["valor"] for l in gerar_linhas(1000))
    assert abs(df["valor"].sum() - esperado) < 0.01
    for consulta in PANDAS.values():
        assert len(consulta(df)) > 0
