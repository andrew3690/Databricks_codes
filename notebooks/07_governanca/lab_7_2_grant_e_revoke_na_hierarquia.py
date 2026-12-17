# Databricks notebook source
# MAGIC %md
# MAGIC # Lab 7.2 — GRANT e REVOKE na hierarquia
# MAGIC
# MAGIC Domínio 7 — Governança e segurança (15%) · 1.5 h · classe `Lab72Grants`
# MAGIC
# MAGIC Crie o grupo ``analistas`` em Settings > Identity and access > Groups; se o Free Edition não
# MAGIC permitir, o lab usa o seu usuário como principal.
# MAGIC
# MAGIC * ``SELECT`` sozinho não basta: precisa de ``USE CATALOG`` e ``USE SCHEMA``.
# MAGIC * ``DENY`` clássico só vale no hive_metastore. No UC a negação é política ABAC DENY (Beta), que vence qualquer GRANT.
# MAGIC * ``REVOKE`` só remove o que foi concedido explicitamente.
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

lab = get_lab("7.2", spark=spark, dbutils=dbutils)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `resolver_principal`

# COMMAND ----------

show(lab.resolver_principal())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `conceder`

# COMMAND ----------

show(lab.conceder())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `revogar_tabela`

# COMMAND ----------

show(lab.revogar_tabela())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `heranca_pelo_schema`
# MAGIC ``GRANT SELECT`` no schema vale para tabelas atuais e futuras.

# COMMAND ----------

show(lab.heranca_pelo_schema())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `limpar_heranca`

# COMMAND ----------

show(lab.limpar_heranca())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tudo de uma vez (opcional)

# COMMAND ----------

# resultado = lab.run()
# print(resultado.summary())
