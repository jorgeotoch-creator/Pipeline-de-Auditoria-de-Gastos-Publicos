"""Experimento da Sprint 3: benchmark em volume (Star Schema x JSON direto).

Hipótese do projeto: a modelagem dimensional reduz o tempo das consultas analíticas em
comparação com usar os arquivos JSON diretamente.

O que o script faz:
  1. Gera N despesas SINTÉTICAS (com o mesmo formato do Portal: valor "2.420,00", data dd/mm/aaaa).
  2. Grava o dado de duas formas: arquivos JSON e Star Schema no schema `bench` do PostgreSQL
     (mesmo DDL e mesma carga da Gold; as tabelas reais `gold`/`silver` NÃO são tocadas).
  3. Roda 3 consultas analíticas em cada lado e mede os tempos.
  4. Salva o resultado em data/bench/resultado.md.

Os dados reais não trazem o município, então as agregações são por UF do favorecido,
órgão superior e favorecido.
"""
from __future__ import annotations

import argparse
import csv
import io
import itertools
import json
import logging
import os
import random
import shutil
import statistics
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from silver.transform import _valor

log = logging.getLogger("experimentos.benchmark")

SQL_DIR = Path(__file__).resolve().parents[1] / "gold"
CHUNK = 20_000
TABELAS = ("dim_tempo", "dim_favorecido", "dim_orgao", "dim_classificacao", "fato_despesa")

UFS = ["AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA",
       "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO"]

COLUNAS_STG = [
    "documento", "data", "fase", "especie", "codigo_favorecido", "nome_favorecido", "uf_favorecido",
    "valor", "codigo_ug", "ug", "codigo_orgao", "orgao", "codigo_orgao_superior", "orgao_superior",
    "funcao", "subfuncao", "programa", "acao", "categoria", "grupo", "elemento", "modalidade",
    "numero_processo", "lote",
]

DDL_STG = """
CREATE TABLE bench.stg_despesas (
    documento text, data date, fase text, especie text,
    codigo_favorecido text, nome_favorecido text, uf_favorecido text,
    valor numeric(18,2),
    codigo_ug text, ug text, codigo_orgao text, orgao text,
    codigo_orgao_superior text, orgao_superior text,
    funcao text, subfuncao text, programa text, acao text,
    categoria text, grupo text, elemento text, modalidade text,
    numero_processo text, lote text,
    carregado_em timestamptz DEFAULT now()
);
"""

SQL = {
    "Gasto por UF do favorecido": """
        SELECT v.uf_favorecido, sum(f.valor) AS total
        FROM bench.fato_despesa f
        JOIN bench.dim_favorecido v ON v.sk_favorecido = f.sk_favorecido
        GROUP BY v.uf_favorecido ORDER BY total DESC""",
    "Gasto por órgão superior e mês": """
        SELECT o.orgao_superior, t.mes, sum(f.valor) AS total
        FROM bench.fato_despesa f
        JOIN bench.dim_orgao o ON o.sk_orgao = f.sk_orgao
        JOIN bench.dim_tempo t ON t.sk_tempo = f.sk_tempo
        GROUP BY o.orgao_superior, t.mes ORDER BY o.orgao_superior, t.mes""",
    "10 maiores favorecidos": """
        SELECT v.nome_favorecido, v.uf_favorecido, sum(f.valor) AS total
        FROM bench.fato_despesa f
        JOIN bench.dim_favorecido v ON v.sk_favorecido = f.sk_favorecido
        GROUP BY v.nome_favorecido, v.uf_favorecido ORDER BY total DESC LIMIT 10""",
}

# Mesmas perguntas, feitas em pandas sobre o JSON (nomes de coluna como vêm da API)
PANDAS = {
    "Gasto por UF do favorecido": lambda df: df.groupby("ufFavorecido")["valor"].sum().sort_values(ascending=False),
    "Gasto por órgão superior e mês": lambda df: df.groupby(["orgaoSuperior", df["data"].dt.month])["valor"].sum(),
    "10 maiores favorecidos": lambda df: df.groupby(["nomeFavorecido", "ufFavorecido"])["valor"].sum().nlargest(10),
}


# ---------- dados sintéticos ----------
def formatar_valor_br(v: float) -> str:
    """2420.0 -> '2.420,00' (o formato em que o Portal entrega o valor)."""
    inteiro, decimal = f"{abs(v):.2f}".split(".")
    inteiro = f"{int(inteiro):,}".replace(",", ".")
    return f"{'-' if v < 0 else ''}{inteiro},{decimal}"


def construir_catalogos(rng: random.Random):
    favorecidos = [
        (str(rng.randrange(10**13, 10**14)), f"FORNECEDOR {i:05d} LTDA", rng.choice(UFS))
        for i in range(3000)
    ]
    unidades = []
    for i in range(400):
        orgao, superior = i % 60, (i % 60) % 20
        unidades.append({
            "codigo_ug": str(160000 + i), "ug": f"UNIDADE GESTORA {i:03d}",
            "codigo_orgao": str(50000 + orgao), "orgao": f"ORGAO {orgao:02d}",
            "codigo_orgao_superior": str(40000 + superior), "orgao_superior": f"MINISTERIO {superior:02d}",
        })
    classificacoes = [{
        "funcao": f"{i % 10:02d} - FUNCAO {i % 10}", "subfuncao": f"{100 + i} - SUBFUNCAO {i}",
        "programa": f"{6000 + i % 25} - PROGRAMA {i % 25}", "acao": f"{20 + i}A0 - ACAO {i}",
        "categoria": "3 - DESPESAS CORRENTES" if i % 5 else "4 - DESPESAS DE CAPITAL",
        "grupo": "3 - Outras Despesas Correntes" if i % 5 else "4 - Investimentos",
        "elemento": f"{30 + i % 20} - ELEMENTO {i % 20}", "modalidade": "90 - Aplicações Diretas",
    } for i in range(50)]
    return favorecidos, unidades, classificacoes


def gerar_linhas(n: int, seed: int = 42):
    rng = random.Random(seed)
    favorecidos, unidades, classificacoes = construir_catalogos(rng)
    inicio = date(2026, 1, 1)
    for i in range(n):
        f = favorecidos[min(int(rng.expovariate(1 / 300)), len(favorecidos) - 1)]  # poucos favorecidos concentram o gasto
        u = unidades[rng.randrange(len(unidades))]
        c = classificacoes[rng.randrange(len(classificacoes))]
        yield {
            "documento": f"{u['codigo_ug']}2026NE{i:07d}",
            "data": inicio + timedelta(days=rng.randrange(323)),
            "fase": "Empenho", "especie": "Não se aplica",
            "codigo_favorecido": f[0], "nome_favorecido": f[1], "uf_favorecido": f[2],
            "valor": round(rng.lognormvariate(8, 1.5), 2),
            **u, **c,
            "numero_processo": f"{rng.randrange(10**4, 10**5)}.{rng.randrange(10**6, 10**7)}/2026-{rng.randrange(10, 99)}",
            "lote": "benchmark",
        }


def para_json(l: dict) -> dict:
    """Linha sintética no formato (camelCase, texto brasileiro) da API do Portal."""
    return {
        "documento": l["documento"], "data": l["data"].strftime("%d/%m/%Y"), "fase": l["fase"],
        "especie": l["especie"], "codigoFavorecido": l["codigo_favorecido"],
        "nomeFavorecido": l["nome_favorecido"], "ufFavorecido": l["uf_favorecido"],
        "valor": formatar_valor_br(l["valor"]), "codigoUg": l["codigo_ug"], "ug": l["ug"],
        "codigoOrgao": l["codigo_orgao"], "orgao": l["orgao"],
        "codigoOrgaoSuperior": l["codigo_orgao_superior"], "orgaoSuperior": l["orgao_superior"],
        "funcao": l["funcao"], "subfuncao": l["subfuncao"], "programa": l["programa"], "acao": l["acao"],
        "categoria": l["categoria"], "grupo": l["grupo"], "elemento": l["elemento"],
        "modalidade": l["modalidade"], "numeroProcesso": l["numero_processo"],
    }


def _csv(linhas: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    for l in linhas:
        w.writerow([l[c].isoformat() if c == "data" else l[c] for c in COLUNAS_STG])
    return buf.getvalue()


def gerar_e_gravar(n: int, pasta_json: Path, copiar=None) -> int:
    """Grava o JSON em páginas de CHUNK registros e entrega o mesmo dado (CSV) ao COPY."""
    pasta_json.mkdir(parents=True, exist_ok=True)
    lote, pagina = [], 0
    for linha in itertools.chain(gerar_linhas(n), [None]):
        if linha is not None:
            lote.append(linha)
        if lote and (linha is None or len(lote) >= CHUNK):
            pagina += 1
            (pasta_json / f"page_{pagina:04d}.json").write_text(
                json.dumps([para_json(l) for l in lote], ensure_ascii=False), encoding="utf-8")
            if copiar:
                copiar(_csv(lote))
            lote = []
    return pagina


# ---------- lado JSON ----------
def ler_json(pasta: Path):
    t0 = time.perf_counter()
    registros: list[dict] = []
    for arq in sorted(pasta.glob("page_*.json")):
        registros.extend(json.loads(arq.read_text(encoding="utf-8")))
    df = pd.json_normalize(registros)
    df["valor"] = df["valor"].map(_valor)  # "2.420,00" -> 2420.0
    df["data"] = pd.to_datetime(df["data"], format="%d/%m/%Y")
    return df, time.perf_counter() - t0


# ---------- lado Star Schema ----------
def reescrever_sql(texto: str, destino: str = "bench") -> str:
    """Reaproveita o DDL e a carga da Gold, apontando para um schema separado."""
    return texto.replace("silver.despesas_documentos", f"{destino}.stg_despesas").replace("gold", destino)


def copiador(engine):
    raw = engine.raw_connection()
    cur = raw.cursor()
    comando = f"COPY bench.stg_despesas ({', '.join(COLUNAS_STG)}) FROM STDIN WITH (FORMAT csv)"

    def copiar(texto: str) -> None:
        cur.copy_expert(comando, io.StringIO(texto))

    def fechar() -> None:
        raw.commit()
        raw.close()

    return copiar, fechar


def medir(fn, repeticoes: int) -> list[float]:
    tempos = []
    for _ in range(repeticoes):
        t0 = time.perf_counter()
        fn()
        tempos.append(time.perf_counter() - t0)
    return tempos


def limpar(engine, pasta_base: Path) -> None:
    with engine.begin() as conn:
        conn.exec_driver_sql("DROP SCHEMA IF EXISTS bench CASCADE")
    shutil.rmtree(pasta_base, ignore_errors=True)


def executar(linhas: int, repeticoes: int, pasta_base: Path, engine) -> str:
    pasta_json = pasta_base / "json"
    shutil.rmtree(pasta_json, ignore_errors=True)
    ddl = reescrever_sql((SQL_DIR / "ddl.sql").read_text(encoding="utf-8"))
    carga = reescrever_sql((SQL_DIR / "load.sql").read_text(encoding="utf-8"))

    log.info("1/4 Gerando %d despesas sintéticas (JSON + COPY para o PostgreSQL)...", linhas)
    with engine.begin() as conn:
        conn.exec_driver_sql("DROP SCHEMA IF EXISTS bench CASCADE")
        conn.exec_driver_sql(ddl)
        conn.exec_driver_sql(DDL_STG)
    copiar, fechar = copiador(engine)
    t0 = time.perf_counter()
    paginas = gerar_e_gravar(linhas, pasta_json, copiar)
    fechar()
    t_geracao = time.perf_counter() - t0

    log.info("2/4 Construindo o Star Schema (mesma carga da Gold)...")
    t0 = time.perf_counter()
    with engine.begin() as conn:
        conn.exec_driver_sql(carga)
    t_etl = time.perf_counter() - t0
    with engine.begin() as conn:
        for tabela in TABELAS:
            conn.exec_driver_sql(f"ANALYZE bench.{tabela}")

    log.info("3/4 Consultas em SQL (Star Schema)...")
    sql_tempos = {}
    with engine.connect() as conn:
        total_fato = conn.exec_driver_sql("SELECT count(*) FROM bench.fato_despesa").scalar()
        for nome, consulta in SQL.items():
            sql_tempos[nome] = medir(lambda c=consulta: conn.exec_driver_sql(c).fetchall(), repeticoes)

    log.info("4/4 Mesmas consultas lendo o JSON direto (pandas)...")
    df, t_carga_json = ler_json(pasta_json)
    pandas_tempos = {nome: medir(lambda f=f: f(df), repeticoes) for nome, f in PANDAS.items()}

    tamanho_mb = sum(a.stat().st_size for a in pasta_json.glob("*.json")) / 1e6
    return montar_relatorio(linhas, total_fato, paginas, tamanho_mb, t_geracao, t_etl,
                            t_carga_json, sql_tempos, pandas_tempos, repeticoes)


def montar_relatorio(linhas, total_fato, paginas, tamanho_mb, t_geracao, t_etl,
                     t_carga_json, sql_tempos, pandas_tempos, repeticoes) -> str:
    out = [
        "# Benchmark em volume: Star Schema x JSON direto", "",
        f"- Registros sintéticos: {linhas:,} ({total_fato:,} na tabela fato)".replace(",", "."),
        f"- JSON: {paginas} arquivos, {tamanho_mb:.0f} MB",
        f"- Tempo para construir o Star Schema (feito uma vez): {t_etl:.1f} s",
        f"- Tempo para ler e preparar o JSON (refeito a cada análise): {t_carga_json:.1f} s",
        f"- Cada consulta foi repetida {repeticoes}x; os valores são medianas.", "",
        "| Consulta | Star Schema (SQL) | JSON direto (ler + consultar) | pandas já na memória | Star x JSON direto |",
        "|---|---|---|---|---|",
    ]
    piores = []
    for nome in SQL:
        sql_med = statistics.median(sql_tempos[nome])
        pd_med = statistics.median(pandas_tempos[nome])
        json_total = t_carga_json + pd_med
        piores.append(sql_med)
        out.append(f"| {nome} | {sql_med * 1000:.1f} ms | {json_total:.2f} s | {pd_med * 1000:.1f} ms | "
                   f"{json_total / sql_med:.0f}x mais rápido |")
    meta = "ATINGIDA" if max(piores) < 3 else "NÃO atingida"
    out += ["", f"Meta do RNF02 (consulta em menos de 3 s): **{meta}** (pior mediana em SQL: {max(piores) * 1000:.1f} ms).", "",
            "Observação: a coluna 'pandas já na memória' mostra o custo só da consulta, depois de o JSON estar carregado. "
            "O ganho do Star Schema vem de não precisar reler e reconverter o JSON a cada análise, "
            "de persistir os dados tipados e de escalar além da memória da máquina."]
    return "\n".join(out)


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark em volume: Star Schema x JSON direto")
    parser.add_argument("--linhas", type=int, default=200_000)
    parser.add_argument("--repeticoes", type=int, default=5)
    parser.add_argument("--limpar", action="store_true", help="apaga o schema bench e os JSONs gerados, e sai")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from common.db import get_engine

    engine = get_engine()
    pasta_base = Path(os.getenv("BRONZE_DIR", "data/bronze")).parent / "bench"
    if args.limpar:
        limpar(engine, pasta_base)
        log.info("Schema bench e arquivos de benchmark removidos.")
        return
    relatorio = executar(args.linhas, args.repeticoes, pasta_base, engine)
    pasta_base.mkdir(parents=True, exist_ok=True)
    (pasta_base / "resultado.md").write_text(relatorio, encoding="utf-8")
    print("\n" + relatorio)


if __name__ == "__main__":
    main()
