-- Recalcula gold.dolar_diario a partir da Silver (parâmetro: run_id).
-- Sem o caractere de porcentagem aqui: o arquivo é executado com parâmetros.
INSERT INTO gold.dolar_diario (
    data_ref, cotacao, variacao_dia_pct, mm_21, mm_63, volatilidade_21d_anual_pct, _run_id
)
WITH dolar AS (
    SELECT o.data_ref, o.valor AS cotacao,
           ln(o.valor / lag(o.valor) OVER (ORDER BY o.data_ref)) AS log_ret,
           lag(o.valor) OVER (ORDER BY o.data_ref) AS cotacao_anterior
    FROM silver.observacao o
    JOIN silver.serie s ON s.codigo = o.codigo_serie
    WHERE s.slug = 'dolar_venda'
),
ind AS (
    SELECT
        data_ref, cotacao, cotacao_anterior,
        CASE WHEN count(*) OVER w21 = 21 THEN avg(cotacao) OVER w21 END                          AS mm_21,
        CASE WHEN count(*) OVER w63 = 63 THEN avg(cotacao) OVER w63 END                          AS mm_63,
        CASE WHEN count(log_ret) OVER w21 = 21 THEN stddev_samp(log_ret) OVER w21 * sqrt(252::numeric) * 100 END AS vol
    FROM dolar
    WINDOW w21 AS (ORDER BY data_ref ROWS BETWEEN 20 PRECEDING AND CURRENT ROW),
           w63 AS (ORDER BY data_ref ROWS BETWEEN 62 PRECEDING AND CURRENT ROW)
)
SELECT
    data_ref,
    cotacao,
    round((cotacao / NULLIF(cotacao_anterior, 0) - 1) * 100, 6),
    round(mm_21, 6),
    round(mm_63, 6),
    round(vol, 6),
    %s
FROM ind
ORDER BY data_ref;
