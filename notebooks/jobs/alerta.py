# Databricks notebook source
# MAGIC %md
# MAGIC # Task `alerta` do job `cert_orders`
# MAGIC
# MAGIC Run if = **At least one failed**. Passe `job_run_id = {{job.run_id}}`.
# MAGIC
# MAGIC Lógica em `cert_labs.jobs.AlertaTask`; este notebook só lê os widgets e chama `run()`.

# COMMAND ----------

# Raiz do repositório no sys.path (sobe a partir daqui até achar a pasta cert_labs)
import os, sys
_root = os.getcwd()
while _root != "/" and not os.path.isdir(os.path.join(_root, "cert_labs")):
    _root = os.path.dirname(_root)
if _root not in sys.path:
    sys.path.insert(0, _root)

# COMMAND ----------

from cert_labs.jobs import AlertaTask

resultado = AlertaTask.from_widgets(dbutils=dbutils, spark=spark).run()
print(resultado)
