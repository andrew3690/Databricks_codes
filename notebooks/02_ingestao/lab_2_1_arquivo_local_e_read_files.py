# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 2.1 — Arquivo local e read_files
# MAGIC
# MAGIC Domínio 2 — Ingestão e carga (21%) · 1.0 h · classe `Lab21ReadFiles`
# MAGIC
# MAGIC Passo 1 é na interface: New > Add or upload data > Create or modify table, schema workspace.cert, revise os tipos sugeridos antes de criar.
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

lab = get_lab("2.1", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `preview`

# COMMAND ----------

show(lab.preview())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `tipos_inferidos`

# COMMAND ----------

show(lab.tipos_inferidos())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `criar_customers_bronze`

# COMMAND ----------

show(lab.criar_customers_bronze())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
