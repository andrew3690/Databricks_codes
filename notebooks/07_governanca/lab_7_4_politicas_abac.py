# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 7.4 — Políticas ABAC (conceitual)
# MAGIC
# MAGIC Domínio 7 — Governança e segurança (15%) · 1.5 h · classe `Lab74Abac`
# MAGIC
# MAGIC Pré-requisitos: máscara do Lab 7.3 removida, tag ``sensivel`` como governed tag e grupo ``financeiro``.
# MAGIC
# MAGIC | Recurso | Escopo | Quando usar |
# MAGIC |---|---|---|
# MAGIC | SET MASK e SET ROW FILTER na tabela | Uma tabela | Poucos casos pontuais |
# MAGIC | Política ABAC (CREATE POLICY) | Catálogo, schema ou tabela, por tag | Regra central para tabelas atuais e futuras |
# MAGIC | Política ABAC DENY | Metastore, catálogo ou schema | Bloquear um privilégio acima de qualquer GRANT |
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

lab = get_lab("7.4", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `marcar_coluna`

# COMMAND ----------

show(lab.marcar_coluna())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `criar_politica`

# COMMAND ----------

show(lab.criar_politica())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `consultar`

# COMMAND ----------

show(lab.consultar())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `remover_politica`

# COMMAND ----------

show(lab.remover_politica())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `desmarcar_coluna`

# COMMAND ----------

show(lab.desmarcar_coluna())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas para fixar
# MAGIC * O que acontece com os arquivos no DROP de uma tabela gerenciada e de uma externa?
# MAGIC * Por que a Databricks recomenda ligar a política ABAC no nível mais alto possível?
# MAGIC
# MAGIC Respostas em `docs/respostas_perguntas.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
