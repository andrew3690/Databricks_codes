# Databricks notebook source
# MAGIC %md
# MAGIC # Task `gerar_lote` do job `cert_orders`
# MAGIC
# MAGIC Recebe `seed` do parâmetro de job `{{job.parameters.seed}}` (e `frac` no Lab 6.1). Idempotente: o mesmo seed não é regravado.
# MAGIC
# MAGIC Lógica em `cert_labs.jobs.GerarLoteTask`; este notebook só lê os widgets e chama `run()`.

# COMMAND ----------

# Raiz do repositório no sys.path (sobe a partir daqui até achar a pasta cert_labs)
import os, sys
_root = os.getcwd()
while _root != "/" and not os.path.isdir(os.path.join(_root, "cert_labs")):
    _root = os.path.dirname(_root)
if _root not in sys.path:
    sys.path.insert(0, _root)

# COMMAND ----------

from cert_labs.jobs import GerarLoteTask

resultado = GerarLoteTask.from_widgets(dbutils=dbutils, spark=spark).run()
print(resultado)
