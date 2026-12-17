# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 6.2 — Skew, shuffle e spill
# MAGIC
# MAGIC Domínio 6 — Troubleshooting e otimização (10%) · 1.5 h · classe `Lab62Skew`
# MAGIC
# MAGIC Abra o query profile (See performance) das duas versões e compare tempo e linhas por operador.
# MAGIC
# MAGIC | Sintoma no Spark UI | Problema | Correção típica |
# MAGIC |---|---|---|
# MAGIC | Duração máxima da task muito acima da mediana | Skew | Salting, AQE skew join, broadcast do lado pequeno |
# MAGIC | Shuffle read/write muito grande | Shuffle excessivo | Filtrar e projetar antes, broadcast join, menos groupBy encadeados |
# MAGIC | Spill (memory) e spill (disk) maiores que zero | Memória insuficiente por partição | Mais partições de shuffle, mais memória no executor |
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

lab = get_lab("6.2", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `agregacao_ingenua`

# COMMAND ----------

show(lab.agregacao_ingenua())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `agregacao_com_salting`

# COMMAND ----------

show(lab.agregacao_com_salting())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
