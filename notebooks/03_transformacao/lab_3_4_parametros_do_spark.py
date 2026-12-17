# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 3.4 — Parâmetros do Spark (conceitual)
# MAGIC
# MAGIC Domínio 3 — Transformação e modelagem (22%) · 1.5 h · classe `Lab34ParametrosSpark`
# MAGIC
# MAGIC No serverless, só ``spark.sql.shuffle.partitions`` pode ser alterado. Compare 8, 200 e auto no
# MAGIC query profile (See performance). O AQE junta partições pequenas, então o número de tasks pode ser
# MAGIC menor que o configurado.
# MAGIC
# MAGIC | Parâmetro | O que controla | Quando mexer |
# MAGIC |---|---|---|
# MAGIC | spark.sql.shuffle.partitions | Partições depois de um shuffle (join, groupBy) | Poucas partições grandes ou muitas pequenas demais |
# MAGIC | spark.default.parallelism | Paralelismo padrão das operações de RDD | Raramente em DataFrame; vale para RDD |
# MAGIC | spark.executor.memory | Memória de cada executor | Spill frequente ou OOM nos executores |
# MAGIC | spark.driver.memory | Memória do driver | collect() grande ou broadcast muito grande |
# MAGIC | spark.sql.autoBroadcastJoinThreshold | Tamanho máximo de tabela para broadcast automático | Tabela pequena que não está sendo broadcast; -1 desliga |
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

lab = get_lab("3.4", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `medir_shuffle_partitions`

# COMMAND ----------

show(lab.medir_shuffle_partitions())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
