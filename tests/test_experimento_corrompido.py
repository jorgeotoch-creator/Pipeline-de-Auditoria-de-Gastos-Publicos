import json

import pandas as pd

from experimentos.gerar_dados_corrompidos import SUBDIR, gerar
from silver.transform import camel_para_snake, particionar, tipar


def _base(tmp_path):
    pasta = tmp_path / SUBDIR / "base"
    pasta.mkdir(parents=True)
    modelo = {
        "documento": "DOC", "data": "04/11/2026", "fase": "Empenho", "especie": "Não se aplica",
        "codigoFavorecido": "54.069.410/0001-18", "favorecido": "54.069.410/0001-18 - X",
        "nomeFavorecido": "X", "ufFavorecido": "RJ", "valor": "2.420,00", "codigoUg": "160410", "ug": "UG",
    }
    registros = [{**modelo, "documento": f"DOC{i}"} for i in range(40)]
    (pasta / "page_0001.json").write_text(json.dumps(registros), encoding="utf-8")


def _silver(pasta):
    registros = json.loads((pasta / "page_0001.json").read_text(encoding="utf-8"))
    df = pd.json_normalize(registros, sep="_")
    df.columns = [camel_para_snake(c) for c in df.columns]
    return particionar(tipar(df))


def test_cenario_parcial_vai_para_quarentena_e_fluxo_continua(tmp_path):
    _base(tmp_path)
    pasta = gerar("parcial", tmp_path, "base")
    ok, q = _silver(pasta)
    assert len(ok) == 25 and len(q) == 5
    assert 100 * len(q) / 30 < 30  # abaixo do limite: não interrompe
    assert all(d.startswith("TESTE-") for d in ok["documento"])


def test_cenario_total_passa_do_limite_e_interrompe(tmp_path):
    _base(tmp_path)
    pasta = gerar("total", tmp_path, "base")
    ok, q = _silver(pasta)
    assert len(ok) == 0 and len(q) == 30
    assert 100 * len(q) / 30 > 30
