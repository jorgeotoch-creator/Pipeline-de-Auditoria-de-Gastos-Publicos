import pytest

from silver import transform
from silver.transform import _valor, particionar, tipar


def registros():
    base = {
        "documento": "160410000012025NE000237", "data": "04/11/2026", "fase": "Empenho",
        "especie": "Não se aplica", "codigoFavorecido": "54.069.410/0001-18",
        "nomeFavorecido": "C. S. P AUTOPECAS LTDA", "ufFavorecido": "RJ", "valor": "2.420,00",
        "codigoUg": "160410", "ug": "4º BATALHAO LOGISTICO", "orgao": "Comando do Exército",
    }
    return [
        base,
        {**base, "documento": "NE2", "valor": "-1.000,50"},                    # estorno
        {**base, "documento": "NE3", "codigoFavorecido": "Sigiloso"},          # sigiloso
        {**base, "documento": "NE4", "codigoFavorecido": None},                # nulo
        {**base, "documento": "NE5", "valor": "abc"},                          # valor inválido
    ]


def montar():
    import pandas as pd
    df = pd.json_normalize(registros(), sep="_")
    df.columns = [transform.camel_para_snake(c) for c in df.columns]
    return tipar(df)


def test_camel_para_snake():
    assert transform.camel_para_snake("codigoOrgaoSuperior") == "codigo_orgao_superior"
    assert transform.camel_para_snake("documento") == "documento"


def test_conversao_de_valor_brasileiro():
    assert _valor("2.420,00") == 2420.0
    assert _valor("-1.000,50") == -1000.5
    assert _valor("1,5") == 1.5
    assert _valor("abc") is None
    assert _valor(None) is None


def test_tipagem_data_e_valor():
    df = montar()
    assert str(df["data"].iloc[0].date()) == "2026-11-04"
    assert df["valor"].iloc[0] == 2420.0


def test_quarentena_separa_linhas_ruins():
    ok, q = particionar(montar())
    assert list(ok["documento"]) == ["160410000012025NE000237"]
    motivos = dict(zip(q["documento"], q["motivo"]))
    assert motivos["NE2"] == "valor_negativo"
    assert motivos["NE3"] == "favorecido_ausente_ou_sigiloso"
    assert motivos["NE4"] == "favorecido_ausente_ou_sigiloso"
    assert "valor_invalido" in motivos["NE5"]


def test_portao_gx_aprova_dado_limpo_e_barra_sujo():
    pytest.importorskip("great_expectations")
    from silver import qualidade

    df = montar()
    ok, _ = particionar(df)
    qualidade.portao(ok)  # não pode levantar erro
    with pytest.raises(qualidade.QualidadeError):
        qualidade.portao(df)  # dado sem filtro tem negativo/nulo/sigiloso
