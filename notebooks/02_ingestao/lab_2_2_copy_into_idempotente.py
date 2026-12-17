# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 2.2 — COPY INTO idempotente
# MAGIC
# MAGIC Domínio 2 — Ingestão e carga (21%) · 1.5 h · classe `Lab22CopyInto`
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

lab = get_lab("2.2", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `criar_tabela`

# COMMAND ----------

show(lab.criar_tabela())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `primeira_carga`

# COMMAND ----------

show(lab.primeira_carga())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `segunda_carga_sem_novidade`
# MAGIC Deve mostrar num_affected_rows = 0.

# COMMAND ----------

show(lab.segunda_carga_sem_novidade())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `novo_lote`

# COMMAND ----------

show(lab.novo_lote())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `carga_do_lote_novo`

# COMMAND ----------

show(lab.carga_do_lote_novo())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `forcar_recarga`
# MAGIC ``force = true`` ignora o registro de arquivos e gera duplicatas.

# COMMAND ----------

show(lab.forcar_recarga())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. `duplicatas`

# COMMAND ----------

show(lab.duplicatas())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas para fixar
# MAGIC * Por que a tabela pode ser criada sem colunas?
# MAGIC * Quando COPY INTO deixa de ser a melhor escolha?
# MAGIC
# MAGIC Respostas em `docs/respostas_perguntas.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
