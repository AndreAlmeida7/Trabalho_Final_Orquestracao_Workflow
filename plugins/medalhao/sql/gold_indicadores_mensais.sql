-- Recalcula gold.indicadores_mensais a partir da Silver (parâmetro: run_id).
-- Executado depois de DELETE na mesma transação: leitores veem a versão antiga ou a nova, nunca vazio.
-- Atenção: sem o caractere de porcentagem aqui, porque o arquivo é executado com parâmetros.
INSERT INTO gold.indicadores_mensais (
    mes, mes_completo, selic_meta_fim_mes, selic_acumulada_mes, cdi_acumulado_mes, dias_uteis,
    ipca_mes, ipca_12m, cdi_12m, juro_real_12m, dolar_medio, dolar_fim_mes, dolar_var_mes_pct, _run_id
)
WITH obs AS (
    SELECT s.slug, o.data_ref, o.valor, date_trunc('month', o.data_ref)::date AS mes
    FROM silver.observacao o
    JOIN silver.serie s ON s.codigo = o.codigo_serie
),
mensal AS (
    SELECT
        mes,
        (array_agg(valor ORDER BY data_ref DESC) FILTER (WHERE slug = 'selic_meta'))[1]       AS selic_meta_fim_mes,
        (exp(sum(ln(1 + valor / 100)) FILTER (WHERE slug = 'selic_diaria')) - 1) * 100         AS selic_acumulada_mes,
        (exp(sum(ln(1 + valor / 100)) FILTER (WHERE slug = 'cdi_diario')) - 1) * 100           AS cdi_acumulado_mes,
        count(*) FILTER (WHERE slug = 'cdi_diario')                                            AS dias_uteis,
        max(valor) FILTER (WHERE slug = 'ipca_mensal')                                         AS ipca_mes,
        avg(valor) FILTER (WHERE slug = 'dolar_venda')                                         AS dolar_medio,
        (array_agg(valor ORDER BY data_ref DESC) FILTER (WHERE slug = 'dolar_venda'))[1]      AS dolar_fim_mes
    FROM obs
    GROUP BY mes
),
-- Garante a sequência contínua de meses: as janelas de 12 linhas abaixo dependem disso.
calendario AS (
    SELECT generate_series(min(mes), max(mes), interval '1 month')::date AS mes FROM mensal
),
base AS (
    SELECT c.mes, m.selic_meta_fim_mes, m.selic_acumulada_mes, m.cdi_acumulado_mes,
           COALESCE(m.dias_uteis, 0) AS dias_uteis, m.ipca_mes, m.dolar_medio, m.dolar_fim_mes
    FROM calendario c
    LEFT JOIN mensal m USING (mes)
),
rolling AS (
    SELECT
        b.*,
        CASE WHEN count(ipca_mes) OVER w12 = 12
             THEN (exp(sum(ln(1 + ipca_mes / 100)) OVER w12) - 1) * 100 END           AS ipca_12m,
        CASE WHEN count(cdi_acumulado_mes) OVER w12 = 12
             THEN (exp(sum(ln(1 + cdi_acumulado_mes / 100)) OVER w12) - 1) * 100 END  AS cdi_12m,
        lag(dolar_fim_mes) OVER (ORDER BY mes)                                         AS dolar_fim_mes_anterior
    FROM base b
    WINDOW w12 AS (ORDER BY mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
)
SELECT
    mes,
    mes < date_trunc('month', (now() AT TIME ZONE 'America/Sao_Paulo'))::date                AS mes_completo,
    round(selic_meta_fim_mes, 4),
    round(selic_acumulada_mes, 6),
    round(cdi_acumulado_mes, 6),
    dias_uteis,
    round(ipca_mes, 4),
    round(ipca_12m, 6),
    round(cdi_12m, 6),
    round(((1 + cdi_12m / 100) / (1 + ipca_12m / 100) - 1) * 100, 6),
    round(dolar_medio, 6),
    round(dolar_fim_mes, 6),
    round((dolar_fim_mes / NULLIF(dolar_fim_mes_anterior, 0) - 1) * 100, 6),
    %s
FROM rolling
ORDER BY mes;
