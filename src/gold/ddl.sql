-- Camada Gold: Star Schema. Grão da tabela fato: 1 linha por documento + fase.
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.dim_tempo (
    sk_tempo   integer  PRIMARY KEY,          -- aaaammdd
    data       date     NOT NULL UNIQUE,
    ano        smallint NOT NULL,
    trimestre  smallint NOT NULL,
    mes        smallint NOT NULL,
    dia        smallint NOT NULL,
    dia_semana smallint NOT NULL              -- 0 = domingo
);

CREATE TABLE IF NOT EXISTS gold.dim_favorecido (
    sk_favorecido     serial PRIMARY KEY,
    codigo_favorecido text   NOT NULL UNIQUE,
    nome_favorecido   text,
    uf_favorecido     text
);

CREATE TABLE IF NOT EXISTS gold.dim_orgao (
    sk_orgao              serial PRIMARY KEY,
    codigo_ug             text   NOT NULL UNIQUE,
    ug                    text,
    codigo_orgao          text,
    orgao                 text,
    codigo_orgao_superior text,
    orgao_superior        text
);

CREATE TABLE IF NOT EXISTS gold.dim_classificacao (
    sk_classificacao serial PRIMARY KEY,
    funcao     text NOT NULL DEFAULT '',
    subfuncao  text NOT NULL DEFAULT '',
    programa   text NOT NULL DEFAULT '',
    acao       text NOT NULL DEFAULT '',
    categoria  text NOT NULL DEFAULT '',
    grupo      text NOT NULL DEFAULT '',
    elemento   text NOT NULL DEFAULT '',
    modalidade text NOT NULL DEFAULT '',
    UNIQUE (funcao, subfuncao, programa, acao, categoria, grupo, elemento, modalidade)
);

CREATE TABLE IF NOT EXISTS gold.fato_despesa (
    sk_fato          bigserial PRIMARY KEY,
    documento        text    NOT NULL,
    fase             text    NOT NULL,
    sk_tempo         integer NOT NULL REFERENCES gold.dim_tempo (sk_tempo),
    sk_favorecido    integer NOT NULL REFERENCES gold.dim_favorecido (sk_favorecido),
    sk_orgao         integer NOT NULL REFERENCES gold.dim_orgao (sk_orgao),
    sk_classificacao integer NOT NULL REFERENCES gold.dim_classificacao (sk_classificacao),
    valor            numeric(18,2) NOT NULL,
    especie          text,
    numero_processo  text,
    lote             text,
    atualizado_em    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (documento, fase)
);

CREATE INDEX IF NOT EXISTS ix_fato_tempo         ON gold.fato_despesa (sk_tempo);
CREATE INDEX IF NOT EXISTS ix_fato_favorecido    ON gold.fato_despesa (sk_favorecido);
CREATE INDEX IF NOT EXISTS ix_fato_orgao         ON gold.fato_despesa (sk_orgao);
CREATE INDEX IF NOT EXISTS ix_fato_classificacao ON gold.fato_despesa (sk_classificacao);
