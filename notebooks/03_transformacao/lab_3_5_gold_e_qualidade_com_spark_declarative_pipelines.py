# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 3.5 — Gold e qualidade com Spark Declarative Pipelines
# MAGIC
# MAGIC Domínio 3 — Transformação e modelagem (22%) · 3.0 h · classe `Lab35PipelineApoio`
# MAGIC
# MAGIC O pipeline em si é declarativo e fica em ``pipelines/cert_orders_sdp`` (veja o README de lá).
# MAGIC Esta classe cobre o que se faz fora dele: event log, lote novo e a comparação dos objetos.
# MAGIC
# MAGIC | Objeto | Guarda dados? | Atualização | Uso típico |
# MAGIC |---|---|---|---|
# MAGIC | View | Não | Recalculada a cada consulta | Lógica leve, segurança, renomear colunas |
# MAGIC | Materialized view | Sim | Refresh, incremental quando possível | Agregações gold para BI |
# MAGIC | Streaming table | Sim | Processa só dados novos (append) | Bronze e silver incrementais |
# MAGIC | Tabela Delta comum | Sim | Escrita explícita (overwrite, merge) | Tabela gold servida a ferramentas de BI |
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

lab = get_lab("3.5", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `expectations_no_event_log`

# COMMAND ----------

show(lab.expectations_no_event_log())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `precos_nulos_na_silver`

# COMMAND ----------

show(lab.precos_nulos_na_silver())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `novo_lote`
# MAGIC Depois deste passo, atualize o pipeline na interface.

# COMMAND ----------

show(lab.novo_lote())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `criar_view_e_tabela`

# COMMAND ----------

show(lab.criar_view_e_tabela())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `tipos_dos_objetos`

# COMMAND ----------

show(lab.tipos_dos_objetos())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perguntas para fixar
# MAGIC * O que acontece em cada modo de violação (manter e registrar, DROP ROW, FAIL UPDATE)?
# MAGIC * Por que uma agregação completa fica melhor em materialized view do que em streaming table?
# MAGIC
# MAGIC Respostas em `docs/respostas_perguntas.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
