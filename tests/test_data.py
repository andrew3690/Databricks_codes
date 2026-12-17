from pyspark.sql import functions as F

from cert_labs.data import OrderBatchGenerator, OrderProcessor


def test_batch_has_nulls_and_duplicates(spark, config):
    gen = OrderBatchGenerator(spark, config)
    df = gen.build_batch(1, frac=0.02).cache()
    base = df.where("o_totalprice IS NOT NULL").dropDuplicates().count()
    assert df.where("o_totalprice IS NULL").count() == OrderBatchGenerator.NULLS_PER_BATCH
    assert df.count() == base + OrderBatchGenerator.NULLS_PER_BATCH + OrderBatchGenerator.DUPS_PER_BATCH
    assert "o_channel" not in df.columns
    assert "o_channel" in gen.build_batch(3, frac=0.02, extra_col=True).columns


def test_drop_batch_is_idempotent(spark, config):
    gen = OrderBatchGenerator(spark, config)
    assert gen.drop_batch(7, frac=0.02) is True
    n = spark.read.json(config.orders_path).count()
    assert gen.drop_batch(7, frac=0.02) is False  # não regrava
    assert spark.read.json(config.orders_path).count() == n
    assert gen.drop_batch(7, frac=0.02, force=True) is True
    assert spark.read.json(config.orders_path).count() == 2 * n
    assert gen.batches_written() == [7]


def test_silver_rules(spark, config):
    gen = OrderBatchGenerator(spark, config)
    gen.drop_batch(1, frac=0.02)
    gen.drop_batch(3, frac=0.02, extra_col=True)
    bronze = spark.read.json(config.orders_path)  # parecido com a inferência do Auto Loader
    proc = OrderProcessor(config)

    typed = proc.cast_types(bronze)
    assert dict(typed.dtypes)["o_totalprice"] == "decimal(18,2)"
    assert dict(typed.dtypes)["o_orderdate"] == "date"
    assert proc.fill_null_prices(typed).where("o_totalprice IS NULL").count() == 0

    silver = proc.to_silver(bronze)
    assert silver.where("o_totalprice IS NULL").count() == 0       # a janela fica com a linha boa
    assert silver.count() == silver.select("o_orderkey").distinct().count()
    assert "items" not in silver.columns and "o_channel" in silver.columns
    assert proc.dedup_simple(typed).count() == silver.count()


def test_explode_pivot_and_salting(spark, config):
    proc = OrderProcessor(config)
    gen = OrderBatchGenerator(spark, config)
    batch = gen.build_batch(2, frac=0.02)
    items = proc.explode_items(batch)
    assert {"o_orderkey", "l_partkey", "l_quantity"} <= set(items.columns)
    assert items.count() == 2 * batch.count()  # 2 itens por pedido nos dados de teste

    pivot = proc.pivot_priority(spark.table("orders"))
    assert "1-URGENT" in pivot.columns and "ano" in pivot.columns

    df = spark.range(20000).withColumn("chave", F.when(F.rand(1) < 0.9, F.lit(1)).otherwise(F.lit(2)))
    naive = {r["chave"]: r["count"] for r in df.groupBy("chave").count().collect()}
    salted = {r["chave"]: r["count"] for r in proc.salted_count(df).collect()}
    assert naive == salted
