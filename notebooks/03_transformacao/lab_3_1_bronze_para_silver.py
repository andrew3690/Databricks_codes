# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 3.1 — Bronze para silver
# MAGIC
# MAGIC Domínio 3 — Transformação e modelagem (22%) · 2.0 h · classe `Lab31BronzeSilver`
# MAGIC
# MAGIC Faça cada passo em Python e em SQL: a prova mostra SQL sempre que possível.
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

lab = get_lab("3.1", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `tipos_e_nulos`

# COMMAND ----------

show(lab.tipos_e_nulos())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `duplicatas`

# COMMAND ----------

show(lab.duplicatas())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `gravar_silver`

# COMMAND ----------

show(lab.gravar_silver())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `silver_em_sql`

# COMMAND ----------

show(lab.silver_em_sql())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `comparar_silvers`

# COMMAND ----------

show(lab.comparar_silvers())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `preparar_lote_novo`
# MAGIC 5 pedidos existentes com preço +10% (UPDATE) e pedidos novos do tpch (INSERT).

# COMMAND ----------

show(lab.preparar_lote_novo())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. `merge_lote_novo`

# COMMAND ----------

show(lab.merge_lote_novo())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
