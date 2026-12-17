# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 2.4 — JSON aninhado
# MAGIC
# MAGIC Domínio 2 — Ingestão e carga (21%) · 1.5 h · classe `Lab24JsonAninhado`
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

lab = get_lab("2.4", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `explode_python`

# COMMAND ----------

show(lab.explode_python())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `conferir_contagem`

# COMMAND ----------

show(lab.conferir_contagem())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `explode_sql_lateral_view`

# COMMAND ----------

show(lab.explode_sql_lateral_view())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `explode_sql_select`

# COMMAND ----------

show(lab.explode_sql_select())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `schema_de_exemplo`
# MAGIC ``schema_of_json`` precisa de literal: usamos uma linha de exemplo.

# COMMAND ----------

show(lab.schema_de_exemplo())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `from_json`

# COMMAND ----------

show(lab.from_json())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. `acesso_por_caminho`

# COMMAND ----------

show(lab.acesso_por_caminho())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
