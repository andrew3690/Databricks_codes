# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 3.2 — Joins e unions
# MAGIC
# MAGIC Domínio 3 — Transformação e modelagem (22%) · 1.5 h · classe `Lab32JoinsUnions`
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

lab = get_lab("3.2", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `inner_vs_left`

# COMMAND ----------

show(lab.inner_vs_left())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `broadcast_nation`
# MAGIC Procure ``BroadcastHashJoin`` no plano impresso.

# COMMAND ----------

show(lab.broadcast_nation())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `cliente_pais_regiao`

# COMMAND ----------

show(lab.cliente_pais_regiao())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `cross_join_regioes_meses`

# COMMAND ----------

show(lab.cross_join_regioes_meses())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `union_vs_union_by_name`

# COMMAND ----------

show(lab.union_vs_union_by_name())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
