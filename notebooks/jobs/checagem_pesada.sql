-- Databricks notebook source
-- MAGIC %md
-- MAGIC # `checagem_pesada` — Lab 4.2, passo 2
-- MAGIC Aponte a task `checagem` para cá **temporariamente**, com timeout de 30 s, e veja **Timed Out**.
-- MAGIC Não rode fora do job: o produto cartesiano consome a cota à toa.

-- COMMAND ----------

SELECT count(*)
FROM samples.tpch.lineitem a
CROSS JOIN samples.tpch.orders b
WHERE a.l_quantity + b.o_shippriority > 10;
