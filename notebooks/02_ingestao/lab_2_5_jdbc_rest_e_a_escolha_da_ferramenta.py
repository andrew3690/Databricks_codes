# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 2.5 — JDBC, REST e a escolha da ferramenta (conceitual)
# MAGIC
# MAGIC Domínio 2 — Ingestão e carga (21%) · 1.5 h · classe `Lab25JdbcRest`
# MAGIC
# MAGIC Use ``RestPaginatedIngestor`` (pode ser bloqueado pela internet restrita do Free Edition) e estude
# MAGIC ``JdbcIngestor`` (usuário e senha via ``dbutils.secrets.get``).
# MAGIC
# MAGIC | Situação | Ferramenta |
# MAGIC |---|---|
# MAGIC | Muitos arquivos chegando sem parar em storage, schema mudando | Auto Loader |
# MAGIC | Carga incremental simples de alguns milhares de arquivos, em SQL | COPY INTO |
# MAGIC | SaaS ou banco corporativo (Salesforce, SQL Server) com CDC | Lakeflow Connect, conector gerenciado |
# MAGIC | Arquivo pequeno vindo do computador | Upload de arquivo local |
# MAGIC | Fonte sem conector, via API | Notebook com cliente REST ou JDBC, orquestrado por um job |
# MAGIC | Ferramenta de terceiros já usada pela empresa | Conector de parceiro (Partner Connect) |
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

lab = get_lab("2.5", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `ingerir_rest`

# COMMAND ----------

show(lab.ingerir_rest())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
