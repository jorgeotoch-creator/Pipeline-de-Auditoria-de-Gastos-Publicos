"""Experimento da Sprint 3: injeta dados corrompidos na camada Bronze.

Parte de registros REAIS já extraídos e sujeita alguns deles:
  - valor negativo (estorno)
  - favorecido sem CNPJ (nulo)
  - favorecido "Sigiloso"
Todos os documentos ganham o prefixo TESTE-, para nunca se confundirem com dados reais.

Cenários:
  parcial -> 5 de 30 linhas sujas (16,7%): a quarentena segura e o fluxo continua
  total   -> 30 de 30 linhas sujas: acima de 30%, o fluxo é interrompido na Silver
"""
from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path

TOTAL = 30
SUBDIR = "despesas_documentos"


def sujar(registro: dict, tipo: str) -> dict:
    r = copy.deepcopy(registro)
    if tipo == "negativo":
        r["valor"] = "-1.500,00"
    elif tipo == "sem_cnpj":
        r["codigoFavorecido"] = None
        r["favorecido"] = None
    elif tipo == "sigiloso":
        r["codigoFavorecido"] = "Sigiloso"
    return r


def gerar(cenario: str, bronze_dir: Path, base: str) -> Path:
    registros: list[dict] = []
    for arq in sorted((bronze_dir / SUBDIR / base).glob("page_*.json")):
        registros += json.loads(arq.read_text(encoding="utf-8"))
    if len(registros) < TOTAL:
        raise SystemExit(f"A pasta base '{base}' tem {len(registros)} registros; precisa de {TOTAL}.")

    registros = [copy.deepcopy(r) for r in registros[:TOTAL]]
    for r in registros:
        r["documento"] = "TESTE-" + str(r["documento"])

    if cenario == "parcial":
        sujeiras = ["negativo", "negativo", "sem_cnpj", "sem_cnpj", "sigiloso"]
        saida = [sujar(r, sujeiras[i]) if i < len(sujeiras) else r for i, r in enumerate(registros)]
    else:
        tipos = ["negativo", "sem_cnpj", "sigiloso"]
        saida = [sujar(r, tipos[i % 3]) for i, r in enumerate(registros)]

    pasta = bronze_dir / SUBDIR / f"teste-corrompido-{cenario}"
    pasta.mkdir(parents=True, exist_ok=True)
    (pasta / "page_0001.json").write_text(json.dumps(saida, ensure_ascii=False), encoding="utf-8")
    return pasta


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera dados corrompidos na Bronze")
    parser.add_argument("--cenario", choices=["parcial", "total"], required=True)
    parser.add_argument("--base", default="2026-11-04", help="pasta real da Bronze usada como modelo")
    args = parser.parse_args()
    pasta = gerar(args.cenario, Path(os.getenv("BRONZE_DIR", "data/bronze")), args.base)
    print(f"Gerado: {pasta}")
    print(f"Agora rode: python -m silver.transform --partition {pasta.name}")


if __name__ == "__main__":
    main()
