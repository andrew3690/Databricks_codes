# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 6.1 — Histórico de execuções
# MAGIC
# MAGIC Domínio 6 — Troubleshooting e otimização (10%) · 1.0 h · classe `Lab61Historico`
# MAGIC
# MAGIC Compare na aba Runs a execução de frac=0.005 com a média e ache a task responsável. No pipeline do Lab 3.5, veja status, tempo por tabela e registros descartados.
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

lab = get_lab("6.1", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `rodar_job_cinco_vezes`
# MAGIC Uma execução por vez pelo SDK (o Free Edition limita tasks simultâneas).

# COMMAND ----------

show(lab.rodar_job_cinco_vezes())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `taxa_falha_e_duracao`

# COMMAND ----------

show(lab.taxa_falha_e_duracao())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `execucoes_fora_do_padrao`

# COMMAND ----------

show(lab.execucoes_fora_do_padrao())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
