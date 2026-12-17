"""Domínio 3 — Transformação e modelagem (22%)."""

from __future__ import annotations

import time

from pyspark.sql import functions as F

from cert_labs.contracts import Lab
from cert_labs.data.generator import OrderBatchGenerator
from cert_labs.data.processor import OrderProcessor


class _OrdersLab(Lab):
    """Base dos labs que usam o ``OrderProcessor``."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.processor = OrderProcessor(self.config)


class Lab31BronzeSilver(_OrdersLab):
    lab_id = "3.1"
    title = "Bronze para silver"
    domain = 3
    hours = 2.0
    notes = "Faça cada passo em Python e em SQL: a prova mostra SQL sempre que possível."

    BASE_COLS = ("o_orderkey", "o_custkey", "o_orderstatus", "o_totalprice", "o_orderdate",
                 "o_orderpriority", "o_clerk", "o_shippriority", "o_comment")

    def steps(self):
        return [self.tipos_e_nulos, self.duplicatas, self.gravar_silver, self.silver_em_sql,
                self.comparar_silvers, self.preparar_lote_novo, self.merge_lote_novo]

    def _typed(self):
        return self.processor.cast_types(self.spark.table(self.t("orders_bronze")))

    def tipos_e_nulos(self) -> dict:
        typed = self._typed()
        return {"bronze": typed.count(),
                "dropna": self.processor.drop_null_prices(typed).count(),
                "coalesce_zerados": self.processor.fill_null_prices(typed).where("o_totalprice = 0").count()}

    def duplicatas(self) -> dict:
        typed = self._typed()
        v1, v2 = self.processor.dedup_simple(typed), self.processor.dedup_best(typed)
        return {"v1_dropDuplicates": v1.count(),
                "v1_precos_nulos": v1.where("o_totalprice IS NULL").count(),
                "v2_row_number": v2.count(),
                "v2_precos_nulos": v2.where("o_totalprice IS NULL").count()}

    def gravar_silver(self) -> str:
        silver = self.processor.to_silver(self.spark.table(self.t("orders_bronze")))
        return self.processor.save(silver, "orders_silver")

    def silver_em_sql(self) -> str:
        cols = self.spark.table(self.t("orders_bronze")).columns
        canal = ", o_channel" if "o_channel" in cols else ""
        self.sql(f"""
            CREATE OR REPLACE TABLE {self.t('orders_silver_sql')} AS
            SELECT o_orderkey, o_custkey, o_orderstatus,
                   CAST(o_totalprice AS DECIMAL(18,2)) AS o_totalprice,
                   TO_DATE(o_orderdate) AS o_orderdate,
                   o_orderpriority, o_clerk, o_shippriority, o_comment{canal}
            FROM {self.t('orders_bronze')}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY o_orderkey
                                       ORDER BY o_totalprice DESC NULLS LAST) = 1""")
        return self.t("orders_silver_sql")

    def comparar_silvers(self) -> dict:
        return {"python": self.spark.table(self.t("orders_silver")).count(),
                "sql": self.spark.table(self.t("orders_silver_sql")).count()}

    def preparar_lote_novo(self) -> dict:
        """5 pedidos existentes com preço +10% (UPDATE) e pedidos novos do tpch (INSERT)."""
        silver = self.spark.table(self.t("orders_silver"))
        alterados = (silver.select(*self.BASE_COLS).limit(5)
                     .withColumn("o_totalprice", (F.col("o_totalprice") * 1.1).cast("decimal(18,2)")))
        novos = (self.spark.table(self.config.source("orders")).sample(fraction=0.0002, seed=99)
                 .join(silver.select("o_orderkey"), "o_orderkey", "left_anti")
                 .select(*self.BASE_COLS)
                 .withColumn("o_totalprice", F.col("o_totalprice").cast("decimal(18,2)")))
        alterados.unionByName(novos).createOrReplaceTempView("lote_novo")
        return {"updates_esperados": alterados.count(), "inserts_esperados": novos.count()}

    def merge_lote_novo(self):
        cols = ", ".join(self.BASE_COLS)
        vals = ", ".join(f"s.{c}" for c in self.BASE_COLS)
        self.sql(f"""
            MERGE INTO {self.t('orders_silver')} AS t
            USING lote_novo AS s
            ON t.o_orderkey = s.o_orderkey
            WHEN MATCHED THEN UPDATE SET t.o_totalprice = s.o_totalprice,
                                         t.o_orderstatus = s.o_orderstatus
            WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})""")
        return (self.sql(f"DESCRIBE HISTORY {self.t('orders_silver')}")
                .orderBy(F.desc("version")).select("version", "operation", "operationMetrics").limit(1))


class Lab32JoinsUnions(Lab):
    lab_id = "3.2"
    title = "Joins e unions"
    domain = 3
    hours = 1.5

    def steps(self):
        return [self.inner_vs_left, self.broadcast_nation, self.cliente_pais_regiao,
                self.cross_join_regioes_meses, self.union_vs_union_by_name]

    def inner_vs_left(self) -> dict:
        orders, cust = self.spark.table(self.t("orders_silver")), self.spark.table(self.t("customers_bronze"))
        cond = orders.o_custkey == cust.c_custkey
        left = orders.join(cust, cond, "left")
        return {"pedidos": orders.count(), "inner": orders.join(cust, cond, "inner").count(),
                "left": left.count(), "sem_cliente": left.where("c_custkey IS NULL").count()}

    def broadcast_nation(self):
        """Procure ``BroadcastHashJoin`` no plano impresso."""
        nation = self.spark.table(self.config.source("nation"))
        df = self.spark.table(self.t("customers_bronze")).join(
            F.broadcast(nation), F.col("c_nationkey") == F.col("n_nationkey"))
        df.explain()
        return df

    def cliente_pais_regiao(self):
        return (self.spark.table(self.config.source("customer"))
                .join(self.spark.table(self.config.source("nation")), F.col("c_nationkey") == F.col("n_nationkey"))
                .join(self.spark.table(self.config.source("region")), F.col("n_regionkey") == F.col("r_regionkey"))
                .groupBy("r_name", "n_name").count().orderBy("r_name", "n_name"))

    def cross_join_regioes_meses(self):
        meses = self.spark.range(1, 13).withColumnRenamed("id", "mes")
        return self.spark.table(self.config.source("region")).select("r_name").crossJoin(meses)

    def union_vs_union_by_name(self) -> dict:
        bronze = self.spark.table(self.t("orders_bronze")).drop("items", "_rescued_data")
        sem_canal = bronze.where("o_channel IS NULL").drop("o_channel")
        com_canal = bronze.where("o_channel IS NOT NULL")
        try:
            sem_canal.union(com_canal).count()
            union_msg = "union funcionou (inesperado)"
        except Exception as exc:  # noqa: BLE001 - a falha é o objetivo
            union_msg = f"union por posição falhou: {type(exc).__name__}"
        por_nome = sem_canal.unionByName(com_canal, allowMissingColumns=True)
        return {"union": union_msg,
                "unionByName": {r["o_channel"]: r["count"] for r in por_nome.groupBy("o_channel").count().collect()}}


class Lab33Agregacoes(_OrdersLab):
    lab_id = "3.3"
    title = "Agregações e estatísticas"
    domain = 3
    hours = 1.0

    def steps(self):
        return [self.por_cliente_mes, self.count_distinct_vs_aproximado, self.describe_summary,
                self.pivot_prioridade]

    def _orders(self):
        return self.spark.table(self.config.source("orders"))

    def por_cliente_mes(self):
        return self.processor.by_customer_month(self._orders()).orderBy(F.desc("total")).limit(20)

    def count_distinct_vs_aproximado(self) -> dict:
        li = self.spark.table(self.config.source("lineitem"))
        t = time.time()
        exato = li.select(F.countDistinct("l_orderkey")).first()[0]
        t_exato = time.time() - t
        t = time.time()
        aprox = li.select(F.approx_count_distinct("l_orderkey", rsd=0.05)).first()[0]
        t_aprox = time.time() - t
        return {"exato": exato, "seg_exato": round(t_exato, 2), "aprox": aprox,
                "seg_aprox": round(t_aprox, 2), "erro_pct": round(100 * abs(aprox - exato) / exato, 2)}

    def describe_summary(self):
        return self._orders().select("o_totalprice").summary("count", "min", "25%", "50%", "75%", "max")

    def pivot_prioridade(self):
        return self.processor.pivot_priority(self._orders())


class Lab34ParametrosSpark(Lab):
    lab_id = "3.4"
    title = "Parâmetros do Spark"
    domain = 3
    hours = 1.5
    conceptual = True
    notes = """
No serverless, só ``spark.sql.shuffle.partitions`` pode ser alterado. Compare 8, 200 e auto no
query profile (See performance). O AQE junta partições pequenas, então o número de tasks pode ser
menor que o configurado.

| Parâmetro | O que controla | Quando mexer |
|---|---|---|
| spark.sql.shuffle.partitions | Partições depois de um shuffle (join, groupBy) | Poucas partições grandes ou muitas pequenas demais |
| spark.default.parallelism | Paralelismo padrão das operações de RDD | Raramente em DataFrame; vale para RDD |
| spark.executor.memory | Memória de cada executor | Spill frequente ou OOM nos executores |
| spark.driver.memory | Memória do driver | collect() grande ou broadcast muito grande |
| spark.sql.autoBroadcastJoinThreshold | Tamanho máximo de tabela para broadcast automático | Tabela pequena que não está sendo broadcast; -1 desliga |
"""

    def steps(self):
        return [self.medir_shuffle_partitions]

    def medir(self, valor: str) -> float:
        self.spark.conf.set("spark.sql.shuffle.partitions", valor)
        t = time.time()
        (self.spark.table(self.config.source("lineitem")).groupBy("l_suppkey")
         .agg(F.sum("l_extendedprice").alias("receita"), F.count("*").alias("linhas")).collect())
        return round(time.time() - t, 2)

    def medir_shuffle_partitions(self, valores=("8", "200", "auto")) -> dict:
        return {v: self.medir(v) for v in valores}


class Lab35PipelineApoio(Lab):
    lab_id = "3.5"
    title = "Gold e qualidade com Spark Declarative Pipelines"
    domain = 3
    hours = 3.0
    notes = """
O pipeline em si é declarativo e fica em ``pipelines/cert_orders_sdp`` (veja o README de lá).
Esta classe cobre o que se faz fora dele: event log, lote novo e a comparação dos objetos.

| Objeto | Guarda dados? | Atualização | Uso típico |
|---|---|---|---|
| View | Não | Recalculada a cada consulta | Lógica leve, segurança, renomear colunas |
| Materialized view | Sim | Refresh, incremental quando possível | Agregações gold para BI |
| Streaming table | Sim | Processa só dados novos (append) | Bronze e silver incrementais |
| Tabela Delta comum | Sim | Escrita explícita (overwrite, merge) | Tabela gold servida a ferramentas de BI |
"""
    questions = ("O que acontece em cada modo de violação (manter e registrar, DROP ROW, FAIL UPDATE)?",
                 "Por que uma agregação completa fica melhor em materialized view do que em streaming table?")

    def steps(self):
        return [self.expectations_no_event_log, self.precos_nulos_na_silver, self.novo_lote,
                self.criar_view_e_tabela, self.tipos_dos_objetos]

    def expectations_no_event_log(self):
        return self.sql(f"""
            SELECT timestamp, details:flow_progress.data_quality.expectations AS expectations
            FROM event_log(TABLE({self.t('orders_silver_sdp')}))
            WHERE event_type = 'flow_progress'
              AND details:flow_progress.data_quality.expectations IS NOT NULL
            ORDER BY timestamp DESC""")

    def precos_nulos_na_silver(self) -> int:
        return self.spark.table(self.t("orders_silver_sdp")).where("o_totalprice IS NULL").count()

    def novo_lote(self) -> bool:
        """Depois deste passo, atualize o pipeline na interface."""
        return OrderBatchGenerator(self.spark, self.config).drop_batch(4)

    def criar_view_e_tabela(self) -> list[str]:
        self.sql(f"CREATE OR REPLACE VIEW {self.t('v_receita_mensal')} AS "
                 f"SELECT mes, receita, round(receita / 1e6, 2) AS receita_milhoes "
                 f"FROM {self.t('receita_mensal')}")
        self.sql(f"CREATE OR REPLACE TABLE {self.t('receita_mensal_tbl')} AS "
                 f"SELECT * FROM {self.t('receita_mensal')}")
        return [self.t("v_receita_mensal"), self.t("receita_mensal_tbl")]

    def tipos_dos_objetos(self):
        return self.sql(f"""
            SELECT table_name, table_type
            FROM {self.config.catalog}.information_schema.tables
            WHERE table_schema = '{self.config.schema}'
              AND table_name IN ('v_receita_mensal', 'receita_mensal', 'orders_silver_sdp', 'receita_mensal_tbl')""")
