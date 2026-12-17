"""Labs que dá para rodar de ponta a ponta com Delta OSS local."""

from cert_labs.data import OrderBatchGenerator
from cert_labs.labs import Lab11DeltaUnityCatalog, Lab31BronzeSilver, Lab32JoinsUnions, Lab33Agregacoes


def test_lab_1_1_time_travel_and_restore(spark, config):
    result = Lab11DeltaUnityCatalog(spark=spark, config=config).run()
    assert result.ok, result.summary()
    out = {s.name: s.output for s in result.steps}
    assert out["criar_tabela"] == 25
    assert out["delete"] == 20
    assert out["time_travel"] == 25
    assert out["restore"] == 25
    ops = [r["operation"] for r in out["historico"].collect()]
    assert ops[:3] == ["CREATE OR REPLACE TABLE AS SELECT", "UPDATE", "DELETE"]


def test_lab_3_1_bronze_to_silver_and_merge(spark, config):
    gen = OrderBatchGenerator(spark, config)
    gen.drop_batch(1, frac=0.02)
    gen.drop_batch(3, frac=0.02, extra_col=True)
    spark.read.json(config.orders_path).write.mode("overwrite").option("overwriteSchema", "true") \
        .format("delta").saveAsTable(config.table("orders_bronze"))

    lab = Lab31BronzeSilver(spark=spark, config=config)
    assert lab.tipos_e_nulos()["dropna"] < lab.tipos_e_nulos()["bronze"]
    dup = lab.duplicatas()
    assert dup["v2_precos_nulos"] == 0 and dup["v1_dropDuplicates"] == dup["v2_row_number"]

    lab.gravar_silver()
    antes = spark.table(config.table("orders_silver")).count()
    esperado = lab.preparar_lote_novo()
    metrics = lab.merge_lote_novo().first()["operationMetrics"]
    assert int(metrics["numTargetRowsUpdated"]) == esperado["updates_esperados"] == 5
    assert int(metrics["numTargetRowsInserted"]) == esperado["inserts_esperados"]
    assert spark.table(config.table("orders_silver")).count() == antes + esperado["inserts_esperados"]


def test_lab_3_2_and_3_3(spark, config):
    spark.table("customer").write.mode("overwrite").format("delta").saveAsTable(config.table("customers_bronze"))
    gen = OrderBatchGenerator(spark, config)
    gen.drop_batch(1, frac=0.02)
    gen.drop_batch(3, frac=0.02, extra_col=True)
    bronze = spark.read.json(config.orders_path)
    bronze.write.mode("overwrite").option("overwriteSchema", "true").format("delta") \
        .saveAsTable(config.table("orders_bronze"))
    Lab31BronzeSilver(spark=spark, config=config).gravar_silver()

    lab = Lab32JoinsUnions(spark=spark, config=config)
    joins = lab.inner_vs_left()
    assert joins["sem_cliente"] == 0 and joins["inner"] == joins["pedidos"]
    assert lab.cross_join_regioes_meses().count() == 60
    unions = lab.union_vs_union_by_name()
    assert unions["union"].startswith("union por posição falhou")
    assert set(unions["unionByName"]) == {None, "web"}

    agg = Lab33Agregacoes(spark=spark, config=config)
    cd = agg.count_distinct_vs_aproximado()
    assert cd["exato"] == 20000 and cd["erro_pct"] < 10
    assert agg.pivot_prioridade().count() > 0
