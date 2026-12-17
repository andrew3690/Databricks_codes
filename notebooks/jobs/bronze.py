# Databricks notebook source
# MAGIC %md
# MAGIC # Task `bronze` do job `cert_orders`
# MAGIC
# MAGIC Auto Loader do Lab 2.3; publica `linhas` em taskValues para o If/else (`{{tasks.bronze.values.linhas}} > 0`). `forcar_falha=true` testa os retries.
# MAGIC
# MAGIC Lógica em `cert_labs.jobs.BronzeTask`; este notebook só lê os widgets e chama `run()`.

# COMMAND ----------

# Raiz do repositório no sys.path (sobe a partir daqui até achar a pasta cert_labs)
import os, sys
_root = os.getcwd()
while _root != "/" and not os.path.isdir(os.path.join(_root, "cert_labs")):
    _root = os.path.dirname(_root)
if _root not in sys.path:
    sys.path.insert(0, _root)

# COMMAND ----------

from cert_labs.jobs import BronzeTask

resultado = BronzeTask.from_widgets(dbutils=dbutils, spark=spark).run()
print(resultado)
