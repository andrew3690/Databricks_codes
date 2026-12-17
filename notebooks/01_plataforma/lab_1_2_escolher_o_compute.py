# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 1.2 — Escolher o compute (conceitual)
# MAGIC
# MAGIC Domínio 1 — Plataforma e compute (6%) · 1.0 h · classe `Lab12EscolherCompute`
# MAGIC
# MAGIC Rode a agregação no notebook serverless e a mesma consulta (``sql_warehouse``) no SQL Editor com o
# MAGIC warehouse. Compare tempo de partida e o Query History.
# MAGIC
# MAGIC | Compute | Quando usar | Ponto de atenção |
# MAGIC |---|---|---|
# MAGIC | Serverless SQL warehouse | BI e SQL ad hoc com muitos usuários simultâneos | Escala por concorrência; partida em segundos |
# MAGIC | Serverless para notebooks e jobs | Python e SQL sem gerenciar cluster | Só Python e SQL; sem RDD e sem JAR |
# MAGIC | Job compute (clássico) | Jobs agendados com configuração própria | DBU mais barato que all-purpose; nasce e morre com o job |
# MAGIC | All-purpose (clássico) | Desenvolvimento interativo compartilhado | DBU mais caro; esquecer ligado custa caro |
# MAGIC | Pro / classic SQL warehouse | SQL quando serverless não está disponível | Partida mais lenta |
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

lab = get_lab("1.2", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `agregacao_serverless`

# COMMAND ----------

show(lab.agregacao_serverless())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas para fixar
# MAGIC * Um job noturno de ETL deve rodar em all-purpose ou job compute? Por quê?
# MAGIC * O que muda no custo com o auto-termination?
# MAGIC
# MAGIC Respostas em `docs/respostas_perguntas.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
