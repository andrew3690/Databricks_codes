-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Task `checagem` (SQL) — conta as linhas da silver do pipeline. Depende de `pipeline`.

-- COMMAND ----------

SELECT count(*) AS linhas_silver,
       count_if(o_totalprice IS NULL) AS precos_nulos
FROM workspace.cert.orders_silver_sdp;
