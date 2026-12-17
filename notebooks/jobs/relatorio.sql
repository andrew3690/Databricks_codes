-- Databricks notebook source
-- MAGIC %md
-- MAGIC # `relatorio` — job `cert_relatorio`, gatilho **Table update** em `orders_silver_sdp` (Lab 4.3)

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.cert.relatorio_prioridade AS
SELECT o_orderpriority, count(*) AS pedidos, sum(o_totalprice) AS receita, current_timestamp() AS gerado_em
FROM workspace.cert.orders_silver_sdp
GROUP BY ALL;

-- COMMAND ----------

SELECT * FROM workspace.cert.relatorio_prioridade ORDER BY o_orderpriority;
