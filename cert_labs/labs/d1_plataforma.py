"""Lab 0 e Domínio 1 — Plataforma e compute (6%)."""

from __future__ import annotations

import time

from pyspark.sql import functions as F

from cert_labs.contracts import Lab
from cert_labs.data.generator import OrderBatchGenerator


class Lab0Setup(Lab):
    lab_id = "0"
    title = "Preparar o projeto"
    domain = 0
    hours = 0.5
    notes = "Cria o schema e o volume de pouso, grava o lote 1 e o CSV de clientes."

    def steps(self):
        return [self.criar_schema_e_volume, self.gerar_lote_inicial]

    def criar_schema_e_volume(self):
        c = self.config
        self.sql(f"CREATE SCHEMA IF NOT EXISTS {c.catalog}.{c.volume_schema}")
        self.sql(f"CREATE VOLUME IF NOT EXISTS {c.catalog}.{c.volume_schema}.{c.volume}")
        return self.sql(f"SHOW VOLUMES IN {c.catalog}.{c.volume_schema}")

    def gerar_lote_inicial(self):
        gen = OrderBatchGenerator(self.spark, self.config)
        return {"lote_1": gen.drop_batch(1), "clientes": gen.write_customers()}


class Lab11DeltaUnityCatalog(Lab):
    lab_id = "1.1"
    title = "Delta e Unity Catalog na prática"
    domain = 1
    hours = 1.0
    notes = ("Versões esperadas: 0 = CREATE, 1 = UPDATE, 2 = DELETE, 3 = RESTORE. "
             "Depois navegue no Catalog Explorer: catálogo, schema, tabela, volume e a aba Lineage.")
    questions = ("O que é o transaction log (_delta_log)?",
                 "Qual a diferença entre time travel e RESTORE?",
                 "Por que o namespace tem três níveis?")

    @property
    def tabela(self) -> str:
        return self.t("nation")

    def steps(self):
        return [self.criar_tabela, self.update, self.delete, self.historico,
                self.time_travel, self.restore, self.detalhe]

    def criar_tabela(self):
        self.sql(f"CREATE OR REPLACE TABLE {self.tabela} AS SELECT * FROM {self.config.source('nation')}")
        return self.spark.table(self.tabela).count()

    def update(self):
        return self.sql(f"UPDATE {self.tabela} SET n_comment = 'atualizado no lab 1.1' "
                        "WHERE n_nationkey IN (0, 1, 2)")

    def delete(self):
        self.sql(f"DELETE FROM {self.tabela} WHERE n_regionkey = 4")
        return self.spark.table(self.tabela).count()  # 25 - 5 = 20

    def historico(self):
        return (self.sql(f"DESCRIBE HISTORY {self.tabela}")
                .select("version", "timestamp", "operation", "operationMetrics")
                .orderBy("version"))

    def time_travel(self, version: int = 1) -> int:
        """Lê uma versão antiga SEM mudar a tabela."""
        return self.sql(f"SELECT count(*) AS n FROM {self.tabela} VERSION AS OF {version}").first()["n"]

    def restore(self, version: int = 1) -> int:
        """Cria um commit novo que devolve a tabela ao estado da versão pedida."""
        self.sql(f"RESTORE TABLE {self.tabela} TO VERSION AS OF {version}")
        return self.spark.table(self.tabela).count()

    def detalhe(self):
        return self.sql(f"DESCRIBE DETAIL {self.tabela}").select(
            "format", "location", "numFiles", "sizeInBytes", "properties")


class Lab12EscolherCompute(Lab):
    lab_id = "1.2"
    title = "Escolher o compute"
    domain = 1
    hours = 1.0
    conceptual = True
    notes = """
Rode a agregação no notebook serverless e a mesma consulta (``sql_warehouse``) no SQL Editor com o
warehouse. Compare tempo de partida e o Query History.

| Compute | Quando usar | Ponto de atenção |
|---|---|---|
| Serverless SQL warehouse | BI e SQL ad hoc com muitos usuários simultâneos | Escala por concorrência; partida em segundos |
| Serverless para notebooks e jobs | Python e SQL sem gerenciar cluster | Só Python e SQL; sem RDD e sem JAR |
| Job compute (clássico) | Jobs agendados com configuração própria | DBU mais barato que all-purpose; nasce e morre com o job |
| All-purpose (clássico) | Desenvolvimento interativo compartilhado | DBU mais caro; esquecer ligado custa caro |
| Pro / classic SQL warehouse | SQL quando serverless não está disponível | Partida mais lenta |
"""
    questions = ("Um job noturno de ETL deve rodar em all-purpose ou job compute? Por quê?",
                 "O que muda no custo com o auto-termination?")

    def steps(self):
        return [self.agregacao_serverless]

    @property
    def sql_warehouse(self) -> str:
        return f"""SELECT l_returnflag, l_linestatus,
       SUM(l_quantity) AS qtd, SUM(l_extendedprice) AS receita,
       AVG(l_discount) AS desconto_medio, COUNT(*) AS linhas
FROM {self.config.source('lineitem')}
GROUP BY ALL ORDER BY ALL"""

    def agregacao_serverless(self):
        t = time.time()
        rows = (self.spark.table(self.config.source("lineitem"))
                .groupBy("l_returnflag", "l_linestatus")
                .agg(F.sum("l_quantity").alias("qtd"), F.sum("l_extendedprice").alias("receita"),
                     F.avg("l_discount").alias("desconto_medio"), F.count("*").alias("linhas"))
                .orderBy("l_returnflag", "l_linestatus").collect())
        return {"segundos": round(time.time() - t, 2), "grupos": len(rows)}
