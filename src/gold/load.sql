-- Carga incremental (UPSERT) da Silver para a Gold. Pode ser reexecutada sem duplicar.

INSERT INTO gold.dim_tempo (sk_tempo, data, ano, trimestre, mes, dia, dia_semana)
SELECT DISTINCT
    to_char(data, 'YYYYMMDD')::integer,
    data::date,
    extract(year FROM data)::smallint,
    extract(quarter FROM data)::smallint,
    extract(month FROM data)::smallint,
    extract(day FROM data)::smallint,
    extract(dow FROM data)::smallint
FROM silver.despesas_documentos
ON CONFLICT (sk_tempo) DO NOTHING;

INSERT INTO gold.dim_favorecido (codigo_favorecido, nome_favorecido, uf_favorecido)
SELECT DISTINCT ON (codigo_favorecido) codigo_favorecido, nome_favorecido, uf_favorecido
FROM silver.despesas_documentos
ORDER BY codigo_favorecido, carregado_em DESC
ON CONFLICT (codigo_favorecido) DO UPDATE
SET nome_favorecido = EXCLUDED.nome_favorecido,
    uf_favorecido   = EXCLUDED.uf_favorecido;

INSERT INTO gold.dim_orgao (codigo_ug, ug, codigo_orgao, orgao, codigo_orgao_superior, orgao_superior)
SELECT DISTINCT ON (codigo_ug) codigo_ug, ug, codigo_orgao, orgao, codigo_orgao_superior, orgao_superior
FROM silver.despesas_documentos
ORDER BY codigo_ug, carregado_em DESC
ON CONFLICT (codigo_ug) DO UPDATE
SET ug = EXCLUDED.ug,
    codigo_orgao = EXCLUDED.codigo_orgao,
    orgao = EXCLUDED.orgao,
    codigo_orgao_superior = EXCLUDED.codigo_orgao_superior,
    orgao_superior = EXCLUDED.orgao_superior;

INSERT INTO gold.dim_classificacao (funcao, subfuncao, programa, acao, categoria, grupo, elemento, modalidade)
SELECT DISTINCT
    COALESCE(funcao, ''), COALESCE(subfuncao, ''), COALESCE(programa, ''), COALESCE(acao, ''),
    COALESCE(categoria, ''), COALESCE(grupo, ''), COALESCE(elemento, ''), COALESCE(modalidade, '')
FROM silver.despesas_documentos
ON CONFLICT DO NOTHING;

INSERT INTO gold.fato_despesa
    (documento, fase, sk_tempo, sk_favorecido, sk_orgao, sk_classificacao,
     valor, especie, numero_processo, lote)
SELECT s.documento, s.fase, t.sk_tempo, f.sk_favorecido, o.sk_orgao, c.sk_classificacao,
       s.valor, s.especie, s.numero_processo, s.lote
FROM (
    SELECT DISTINCT ON (documento, fase) *
    FROM silver.despesas_documentos
    ORDER BY documento, fase, carregado_em DESC
) s
JOIN gold.dim_tempo t         ON t.data = s.data::date
JOIN gold.dim_favorecido f    ON f.codigo_favorecido = s.codigo_favorecido
JOIN gold.dim_orgao o         ON o.codigo_ug = s.codigo_ug
JOIN gold.dim_classificacao c ON c.funcao     = COALESCE(s.funcao, '')
                             AND c.subfuncao  = COALESCE(s.subfuncao, '')
                             AND c.programa   = COALESCE(s.programa, '')
                             AND c.acao       = COALESCE(s.acao, '')
                             AND c.categoria  = COALESCE(s.categoria, '')
                             AND c.grupo      = COALESCE(s.grupo, '')
                             AND c.elemento   = COALESCE(s.elemento, '')
                             AND c.modalidade = COALESCE(s.modalidade, '')
ON CONFLICT (documento, fase) DO UPDATE
SET sk_tempo         = EXCLUDED.sk_tempo,
    sk_favorecido    = EXCLUDED.sk_favorecido,
    sk_orgao         = EXCLUDED.sk_orgao,
    sk_classificacao = EXCLUDED.sk_classificacao,
    valor            = EXCLUDED.valor,
    especie          = EXCLUDED.especie,
    numero_processo  = EXCLUDED.numero_processo,
    lote             = EXCLUDED.lote,
    atualizado_em    = now();
