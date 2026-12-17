# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 1.1 — Delta e Unity Catalog na prática
# MAGIC
# MAGIC Domínio 1 — Plataforma e compute (6%) · 1.0 h · classe `Lab11DeltaUnityCatalog`
# MAGIC
# MAGIC Versões esperadas: 0 = CREATE, 1 = UPDATE, 2 = DELETE, 3 = RESTORE. Depois navegue no Catalog Explorer: catálogo, schema, tabela, volume e a aba Lineage.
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

lab = get_lab("1.1", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `criar_tabela`

# COMMAND ----------

show(lab.criar_tabela())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `update`

# COMMAND ----------

show(lab.update())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `delete`

# COMMAND ----------

show(lab.delete())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `historico`

# COMMAND ----------

show(lab.historico())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `time_travel`
# MAGIC Lê uma versão antiga SEM mudar a tabela.

# COMMAND ----------

show(lab.time_travel())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `restore`
# MAGIC Cria um commit novo que devolve a tabela ao estado da versão pedida.

# COMMAND ----------

show(lab.restore())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. `detalhe`

# COMMAND ----------

show(lab.detalhe())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas para fixar
# MAGIC * O que é o transaction log (_delta_log)?
# MAGIC * Qual a diferença entre time travel e RESTORE?
# MAGIC * Por que o namespace tem três níveis?
# MAGIC
# MAGIC Respostas em `docs/respostas_perguntas.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
