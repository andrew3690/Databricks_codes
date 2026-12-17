# Lab 3.5, passo 3 — a mesma silver em Python
# Fica no mesmo pipeline do arquivo SQL (o Free Edition só deixa um pipeline ativo),
# por isso o nome da tabela é diferente: orders_silver_sdp_py.

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(name="orders_silver_sdp_py", comment="Silver de pedidos, versão Python")
@dp.expect_or_drop("preco_ok", "o_totalprice IS NOT NULL")
@dp.expect_or_fail("chave_ok", "o_orderkey IS NOT NULL")
@dp.expect("data_ok", "o_orderdate >= '1990-01-01'")
def orders_silver_sdp_py():
    return (
        spark.readStream.table("orders_bronze_sdp")
        .select(
            "o_orderkey",
            "o_custkey",
            F.col("o_totalprice").cast("decimal(18,2)").alias("o_totalprice"),
            F.col("o_orderdate").cast("date").alias("o_orderdate"),
            "o_orderpriority",
        )
    )
