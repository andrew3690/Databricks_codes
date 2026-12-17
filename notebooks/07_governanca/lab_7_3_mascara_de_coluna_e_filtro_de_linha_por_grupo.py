# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 7.3 — Máscara de coluna e filtro de linha por grupo
# MAGIC
# MAGIC Domínio 7 — Governança e segurança (15%) · 1.5 h · classe `Lab73MascaraFiltro`
# MAGIC
# MAGIC Sem grupos, use ``usar_current_user('seu-email')`` antes de consultar para ver o efeito. Remova a máscara e o filtro antes do Lab 7.4.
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

lab = get_lab("7.3", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `criar_funcao_mascara`

# COMMAND ----------

show(lab.criar_funcao_mascara())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `aplicar_mascara`

# COMMAND ----------

show(lab.aplicar_mascara())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `criar_funcao_filtro`

# COMMAND ----------

show(lab.criar_funcao_filtro())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `aplicar_filtro`

# COMMAND ----------

show(lab.aplicar_filtro())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `consultar`
# MAGIC Fora dos grupos: preço nulo e pedidos urgentes somem.

# COMMAND ----------

show(lab.consultar())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `remover`

# COMMAND ----------

show(lab.remover())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
