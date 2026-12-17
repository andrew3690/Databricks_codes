# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 6.3 — Liquid Clustering e predictive optimization
# MAGIC
# MAGIC Domínio 6 — Troubleshooting e otimização (10%) · 1.0 h · classe `Lab63LiquidClustering`
# MAGIC
# MAGIC Liquid Clustering substitui particionamento e Z-order e não combina com eles. CLUSTER BY AUTO só em tabelas gerenciadas do UC e depende de predictive optimization, que roda sozinha OPTIMIZE, VACUUM, ANALYZE e escolhe as chaves.
# MAGIC
# MAGIC Cada célula abaixo chama um passo do lab. Rode na ordem; `lab.run()` (última célula) executa tudo de uma vez e devolve um resumo.

# COMMAND ----------

# Raiz do repositório no sys.path (sobe a partir daqui até achar a pasta cert_labs)
import os, sys
_root = os.getcwd()
while _root != "/" and not os.path.isdir(os.path.join(_root, "cert_labs")):
    _root = os.path.dirname(_root)
if _root not in sys.path:
    sys.path.insert(0, _root)

# COMMAND ----------

from cert_labs.registry import get_lab
from cert_labs.runtime import show

lab = get_lab("6.3", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `criar_com_cluster_by`

# COMMAND ----------

show(lab.criar_com_cluster_by())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `optimize`

# COMMAND ----------

show(lab.optimize())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `clustering_columns`

# COMMAND ----------

show(lab.clustering_columns())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `trocar_chaves`
# MAGIC Troca as chaves sem reescrever os dados.

# COMMAND ----------

show(lab.trocar_chaves())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `cluster_by_auto`

# COMMAND ----------

show(lab.cluster_by_auto())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `historico`

# COMMAND ----------

show(lab.historico())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
