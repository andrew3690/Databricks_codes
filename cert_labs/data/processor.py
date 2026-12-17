"""Transformações de pedidos (Domínio 3), apoiadas no contrato ``BaseDataProcessorSpark``."""

from __future__ import annotations

from BaseDataProcessorSpark import BaseDataProcessorSpark
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cert_labs.config import LabConfig


class OrderProcessor(BaseDataProcessorSpark):
    """
    Especializa ``BaseDataProcessorSpark`` para o mini-lakehouse de pedidos.

    Reaproveita os métodos herdados (``change_data_types``, ``preencher_valores_nulos``,
    ``drop_duplicates``, ``pivot_or_unpivot``, ``export_to_db``...) e acrescenta as regras
    bronze → silver cobradas na prova.
    """

    SILVER_COLUMNS = ("o_orderkey", "o_custkey", "o_orderstatus", "o_totalprice", "o_orderdate",
                      "o_orderpriority", "o_clerk", "o_shippriority", "o_comment", "o_channel")
    TYPES = {"o_orderdate": "date", "o_totalprice": "decimal(18,2)"}

    def __init__(self, config: LabConfig | None = None):
        self.config = config or LabConfig()
        super().__init__(input_directory=self.config.landing,
                         output_directory=self.config.landing,
                         catalog=self.config.catalog)

    # --- Lab 3.1 ---------------------------------------------------------------
    def cast_types(self, df: DataFrame) -> DataFrame:
        """``o_orderdate`` string → date; ``o_totalprice`` double → decimal(18,2)."""
        return self.change_data_types(df, self.TYPES)

    def drop_null_prices(self, df: DataFrame) -> DataFrame:
        return df.dropna(subset=["o_totalprice"])

    def fill_null_prices(self, df: DataFrame) -> DataFrame:
        return df.withColumn("o_totalprice",
                             F.coalesce("o_totalprice", F.lit(0).cast("decimal(18,2)")))

    def dedup_simple(self, df: DataFrame) -> DataFrame:
        """``dropDuplicates`` por chave: escolhe uma linha qualquer."""
        return self.drop_duplicates(df, ["o_orderkey"])

    def dedup_best(self, df: DataFrame) -> DataFrame:
        """Janela ordenada: fica com a linha de maior preço, nulos por último (determinístico)."""
        w = Window.partitionBy("o_orderkey").orderBy(F.col("o_totalprice").desc_nulls_last())
        return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    def to_silver(self, bronze: DataFrame) -> DataFrame:
        df = self.dedup_best(self.cast_types(bronze))
        return self.selecionar_colunas(df, [c for c in self.SILVER_COLUMNS if c in df.columns])

    def save(self, df: DataFrame, table: str) -> str:
        """Grava via ``export_to_db`` herdado (overwrite + overwriteSchema + userMetadata)."""
        self.set_df(df)
        self.export_to_db(self.config.schema, table)
        return self.config.table(table)

    # --- Lab 2.4 ---------------------------------------------------------------
    @staticmethod
    def explode_items(df: DataFrame) -> DataFrame:
        return (df.select("o_orderkey", F.explode("items").alias("item"))
                  .select("o_orderkey", "item.*"))

    # --- Lab 3.3 ---------------------------------------------------------------
    @staticmethod
    def by_customer_month(orders: DataFrame) -> DataFrame:
        return (orders.groupBy("o_custkey", F.date_trunc("month", "o_orderdate").alias("mes"))
                .agg(F.sum("o_totalprice").alias("total"),
                     F.avg("o_totalprice").alias("ticket_medio"),
                     F.count("*").alias("pedidos")))

    def pivot_priority(self, orders: DataFrame) -> DataFrame:
        """Pivot por prioridade usando o ``pivot_or_unpivot`` herdado."""
        df = orders.withColumn("ano", F.year("o_orderdate"))
        return self.pivot_or_unpivot(df, "pivot", index_columns="ano", pivot_column="o_orderpriority",
                                     value_column="o_orderkey", agg_func="count").orderBy("ano")

    # --- Lab 6.2 ---------------------------------------------------------------
    @staticmethod
    def salted_count(df: DataFrame, key: str = "chave", buckets: int = 16) -> DataFrame:
        """Agrega em duas etapas espalhando a chave quente em ``buckets`` partes."""
        salted = df.withColumn("sal", (F.rand() * buckets).cast("int"))
        return (salted.groupBy(key, "sal").count()
                .groupBy(key).agg(F.sum("count").alias("count")))
