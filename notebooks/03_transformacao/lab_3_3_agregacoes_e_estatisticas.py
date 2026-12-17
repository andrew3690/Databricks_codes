# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 3.3 — Agregações e estatísticas
# MAGIC
# MAGIC Domínio 3 — Transformação e modelagem (22%) · 1.0 h · classe `Lab33Agregacoes`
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

lab = get_lab("3.3", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `por_cliente_mes`

# COMMAND ----------

show(lab.por_cliente_mes())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `count_distinct_vs_aproximado`

# COMMAND ----------

show(lab.count_distinct_vs_aproximado())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `describe_summary`

# COMMAND ----------

show(lab.describe_summary())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `pivot_prioridade`

# COMMAND ----------

show(lab.pivot_prioridade())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
