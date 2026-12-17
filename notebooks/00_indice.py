# Databricks notebook source
# MAGIC %md
# MAGIC # Índice dos labs — Databricks Data Engineer Associate
# MAGIC
# MAGIC Todos os labs cumprem o contrato `cert_labs.contracts.Lab`. Comece por `00_setup/lab_0_preparar_o_projeto`.
# MAGIC Labs de interface (jobs, bundle) e conceituais: `describe()` abaixo mostra o roteiro.

# COMMAND ----------

# Raiz do repositório no sys.path (sobe a partir daqui até achar a pasta cert_labs)
import os, sys
_root = os.getcwd()
while _root != "/" and not os.path.isdir(os.path.join(_root, "cert_labs")):
    _root = os.path.dirname(_root)
if _root not in sys.path:
    sys.path.insert(0, _root)

# COMMAND ----------

from cert_labs.registry import catalog_rows, get_lab

display(spark.createDataFrame(catalog_rows()))

# COMMAND ----------

# Roteiro de qualquer lab, por exemplo o 4.2:
print(get_lab("4.2", spark=spark, dbutils=dbutils).describe())
