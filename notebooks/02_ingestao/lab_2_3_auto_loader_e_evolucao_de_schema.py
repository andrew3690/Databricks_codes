# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 2.3 — Auto Loader e evolução de schema
# MAGIC
# MAGIC Domínio 2 — Ingestão e carga (21%) · 2.5 h · classe `Lab23AutoLoader`
# MAGIC
# MAGIC O stream em modo ``rescue`` é iniciado antes do lote 3: se começasse depois, a inferência inicial
# MAGIC já veria ``o_channel`` e nada iria para ``_rescued_data``.
# MAGIC
# MAGIC | Modo | Coluna nova chega | O stream |
# MAGIC |---|---|---|
# MAGIC | addNewColumns (padrão sem schema fixo) | Entra no schema | Falha uma vez, passa ao reiniciar |
# MAGIC | rescue | Vai para _rescued_data | Não falha; schema não muda |
# MAGIC | failOnNewColumns | Não entra | Falha até você mudar o schema ou os arquivos |
# MAGIC | none (padrão com schema fornecido) | Ignorada | Não falha |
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

lab = get_lab("2.3", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `primeira_execucao`

# COMMAND ----------

show(lab.primeira_execucao())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `preparar_rescue`

# COMMAND ----------

show(lab.preparar_rescue())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `lote_com_coluna_nova`

# COMMAND ----------

show(lab.lote_com_coluna_nova())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `execucao_que_falha`
# MAGIC No addNewColumns o stream falha uma vez e atualiza o schema. Anote a mensagem.

# COMMAND ----------

show(lab.execucao_que_falha())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `execucao_apos_evolucao`

# COMMAND ----------

show(lab.execucao_apos_evolucao())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `execucao_rescue`

# COMMAND ----------

show(lab.execucao_rescue())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
