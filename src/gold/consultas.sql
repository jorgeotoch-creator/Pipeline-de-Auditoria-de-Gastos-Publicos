-- Consultas analíticas para o benchmark (meta: < 3 segundos). Use EXPLAIN ANALYZE para medir.

-- 1) Gasto total por órgão superior em um mês
SELECT o.orgao_superior, sum(f.valor) AS total
FROM gold.fato_despesa f
JOIN gold.dim_orgao o  ON o.sk_orgao = f.sk_orgao
JOIN gold.dim_tempo t  ON t.sk_tempo = f.sk_tempo
WHERE t.ano = 2026 AND t.mes = 11
GROUP BY o.orgao_superior
ORDER BY total DESC
LIMIT 10;

-- 2) Maiores favorecidos por valor
SELECT v.nome_favorecido, v.uf_favorecido, sum(f.valor) AS total
FROM gold.fato_despesa f
JOIN gold.dim_favorecido v ON v.sk_favorecido = f.sk_favorecido
GROUP BY v.nome_favorecido, v.uf_favorecido
ORDER BY total DESC
LIMIT 10;

-- 3) Quarentena: o que foi barrado e por quê
SELECT motivo, count(*) AS linhas
FROM silver.despesas_quarentena
GROUP BY motivo
ORDER BY linhas DESC;
