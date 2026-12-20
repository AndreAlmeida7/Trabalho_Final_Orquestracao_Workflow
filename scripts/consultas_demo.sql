-- Consultas para a demo / vídeo. Rode com:
--   docker compose exec -T dw psql -U medalhao -d medalhao < scripts/consultas_demo.sql
-- ou cole no DBeaver (localhost:5433, medalhao/medalhao).

-- 1) Foto atual dos indicadores (Gold)
SELECT * FROM gold.vw_painel_atual;

-- 2) Últimos meses
SELECT mes, mes_completo, selic_meta_fim_mes, cdi_acumulado_mes, ipca_mes, ipca_12m, cdi_12m,
       juro_real_12m, dolar_fim_mes, dolar_var_mes_pct
FROM gold.indicadores_mensais ORDER BY mes DESC LIMIT 12;

-- 3) Dólar com indicadores técnicos
SELECT * FROM gold.dolar_diario ORDER BY data_ref DESC LIMIT 10;

-- 4) Idempotência: 1 linha por série por data, sem duplicidade
SELECT s.slug, count(*) AS linhas, count(DISTINCT o.data_ref) AS datas_distintas,
       min(o.data_ref) AS desde, max(o.data_ref) AS ate
FROM silver.observacao o JOIN silver.serie s ON s.codigo = o.codigo_serie
GROUP BY s.slug ORDER BY s.slug;

-- 5) Revisões feitas pelo BCB (valor mudou entre extrações)
SELECT codigo_serie, data_ref, valor_anterior, valor, _atualizado_em
FROM silver.observacao WHERE valor_anterior IS NOT NULL ORDER BY _atualizado_em DESC;

-- 6) Quarentena
SELECT codigo_serie, motivo, registro, _bronze_chave FROM silver.observacao_rejeitada ORDER BY id DESC LIMIT 20;

-- 7) Controle de consumo da Bronze (CDC por objeto)
SELECT chave, etag, registros, validos, rejeitados, duplicados, processado_em
FROM silver.controle_bronze ORDER BY processado_em DESC LIMIT 20;

-- 8) Auditoria das execuções por camada (reexecutar a mesma run incrementa "execucoes")
SELECT camada, run_id, execucoes, resumo, registrado_em
FROM ops.auditoria_execucao ORDER BY registrado_em DESC LIMIT 20;
