# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 7.1 — Tabelas gerenciadas e externas (conceitual)
# MAGIC
# MAGIC Domínio 7 — Governança e segurança (15%) · 1.0 h · classe `Lab71GerenciadasExternas`
# MAGIC
# MAGIC No Free Edition não há external location; o lado externo é só estudo:
# MAGIC
# MAGIC     CREATE TABLE t LOCATION 's3://...'   -- exige EXTERNAL LOCATION; no DROP só os metadados somem
# MAGIC     ALTER TABLE t SET MANAGED            -- externa vira gerenciada sem perder o histórico
# MAGIC     ALTER TABLE t UNSET MANAGED          -- desfaz a conversão (em até 14 dias)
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

lab = get_lab("7.1", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `describe_extended`
# MAGIC Confira ``Type: MANAGED`` e a localização.

# COMMAND ----------

show(lab.describe_extended())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `criar_copia`

# COMMAND ----------

show(lab.criar_copia())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `drop_copia`

# COMMAND ----------

show(lab.drop_copia())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `tabelas_dropadas`

# COMMAND ----------

show(lab.tabelas_dropadas())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `undrop_copia`
# MAGIC Prazo de 7 dias. Com várias dropadas de mesmo nome: ``UNDROP TABLE WITH ID '<id>'``.

# COMMAND ----------

show(lab.undrop_copia())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
