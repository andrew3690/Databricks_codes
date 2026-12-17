"""
Testes locais (fora do Databricks) com PySpark + Delta OSS.

As tabelas de origem do ``samples.tpch`` são substituídas por temp views pequenas com os
mesmos nomes e tipos de coluna; o volume de pouso vira uma pasta temporária.
"""

import datetime
import os
import random
import sys
from decimal import Decimal

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    builder = (SparkSession.builder.master("local[2]").appName("cert_labs_tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.warehouse.dir", warehouse)
               .config("spark.sql.sources.default", "delta")  # como no Databricks
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    _create_tpch_views(session)
    session.sql("CREATE DATABASE IF NOT EXISTS cert")
    yield session
    session.stop()


def _create_tpch_views(spark):
    rnd = random.Random(0)
    prios = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"]
    orders = [(i, rnd.randint(1, 50), "O", Decimal(f"{rnd.uniform(1000, 9000):.2f}"),
               datetime.date(1995, 1, 1) + datetime.timedelta(days=i % 700), rnd.choice(prios),
               "Clerk#1", 0, "c") for i in range(1, 20001)]
    spark.createDataFrame(orders, "o_orderkey bigint, o_custkey bigint, o_orderstatus string, "
                          "o_totalprice decimal(18,2), o_orderdate date, o_orderpriority string, "
                          "o_clerk string, o_shippriority int, o_comment string").createOrReplaceTempView("orders")
    items = [(o, ln, rnd.randint(1, 500), Decimal("3.00"), Decimal("100.00"), Decimal("0.05"))
             for o in range(1, 20001) for ln in range(1, 3)]
    spark.createDataFrame(items, "l_orderkey bigint, l_linenumber int, l_partkey bigint, "
                          "l_quantity decimal(18,2), l_extendedprice decimal(18,2), "
                          "l_discount decimal(18,2)").createOrReplaceTempView("lineitem")
    spark.createDataFrame([(i, f"Cliente {i}", i % 25) for i in range(1, 51)],
                          "c_custkey bigint, c_name string, c_nationkey bigint").createOrReplaceTempView("customer")
    spark.createDataFrame([(i, f"PAIS{i}", i % 5, "x") for i in range(25)],
                          "n_nationkey bigint, n_name string, n_regionkey bigint, n_comment string"
                          ).createOrReplaceTempView("nation")
    spark.createDataFrame([(i, f"REG{i}") for i in range(5)],
                          "r_regionkey bigint, r_name string").createOrReplaceTempView("region")


@pytest.fixture()
def config(tmp_path):
    from cert_labs.config import LabConfig

    return LabConfig(catalog="spark_catalog", schema="cert", source_prefix="",
                     landing_root=str(tmp_path / "landing"))
