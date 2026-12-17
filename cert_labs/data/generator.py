"""Lab 0 — gerador de lotes de pedidos em JSON aninhado, com nulos e duplicatas de propósito."""

from __future__ import annotations

import json
import os
from datetime import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cert_labs.config import LabConfig


class OrderBatchGenerator:
    """
    Grava lotes em ``<landing>/orders``. Cada lote tem 10 linhas com ``o_totalprice`` nulo e
    10 duplicatas exatas.

    Diferente do PDF, ``drop_batch`` é **idempotente**: grava um marcador em
    ``<landing>/_markers/seed=<n>.json`` e não regrava o mesmo seed (a não ser com ``force=True``).
    Assim rodar uma célula ou um job duas vezes não duplica o lote.
    """

    NULLS_PER_BATCH = 10
    DUPS_PER_BATCH = 10
    ITEM_FIELDS = ("l_linenumber", "l_partkey", "l_quantity", "l_extendedprice", "l_discount")

    def __init__(self, spark, config: LabConfig | None = None):
        self.spark = spark
        self.config = config or LabConfig()

    # --- construção (pura, testável) ----------------------------------------
    def build_batch(self, seed: int, frac: float = 0.0005, extra_col: bool = False) -> DataFrame:
        orders = self.spark.table(self.config.source("orders"))
        items = self.spark.table(self.config.source("lineitem"))

        o = orders.sample(fraction=frac, seed=seed)
        li = (items.join(o.select(F.col("o_orderkey").alias("l_orderkey")), "l_orderkey")
              .groupBy("l_orderkey")
              .agg(F.collect_list(F.struct(*self.ITEM_FIELDS)).alias("items")))
        df = o.join(li, o.o_orderkey == li.l_orderkey).drop("l_orderkey")
        dirty = df.limit(self.NULLS_PER_BATCH).withColumn(
            "o_totalprice", F.lit(None).cast("decimal(18,2)"))
        dups = df.limit(self.DUPS_PER_BATCH)
        out = df.unionByName(dirty).unionByName(dups)
        if extra_col:  # Lab 2.3: schema evolution
            out = out.withColumn("o_channel", F.lit("web"))
        return out

    # --- gravação -------------------------------------------------------------
    def drop_batch(self, seed: int, frac: float = 0.0005, extra_col: bool = False,
                   force: bool = False) -> bool:
        """Grava o lote ``seed``. Retorna False se ele já existia (e nada foi gravado)."""
        marker = self._marker(f"seed={seed}")
        if not force and os.path.exists(marker):
            print(f"Lote seed={seed} já gravado antes ({marker}); nada a fazer. Use force=True para regravar.")
            return False
        self.build_batch(seed, frac, extra_col).write.mode("append").json(self.config.orders_path)
        self._touch(marker, {"seed": seed, "frac": frac, "extra_col": extra_col})
        print(f"Lote seed={seed} frac={frac} extra_col={extra_col} gravado em {self.config.orders_path}")
        return True

    def write_customers(self, force: bool = False) -> bool:
        """CSV de clientes dos labs 2.1 e 3.2 (gravado uma vez)."""
        marker = self._marker("customers")
        if not force and os.path.exists(marker):
            print("Clientes já gravados.")
            return False
        (self.spark.table(self.config.source("customer"))
         .write.mode("overwrite").option("header", True).csv(self.config.customers_path))
        self._touch(marker, {"table": self.config.source("customer")})
        print(f"Clientes gravados em {self.config.customers_path}")
        return True

    def batches_written(self) -> list[int]:
        """Seeds já gravados, segundo os marcadores."""
        if not os.path.isdir(self.config.markers_path):
            return []
        return sorted(int(f[5:-5]) for f in os.listdir(self.config.markers_path)
                      if f.startswith("seed=") and f.endswith(".json"))

    # --- marcadores -----------------------------------------------------------
    def _marker(self, name: str) -> str:
        return f"{self.config.markers_path}/{name}.json"

    @staticmethod
    def _touch(path: str, payload: dict) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as fh:
            json.dump({**payload, "written_at": datetime.now().isoformat()}, fh)
