from types import SimpleNamespace

import pytest

from cert_labs.ingestion import AutoLoaderBronze, CopyIntoLoader, RestPaginatedIngestor
from cert_labs.jobs import TASKS, BronzeTask, GerarLoteTask


def test_copy_into_statement():
    loader = CopyIntoLoader(None, "/Volumes/w/c/l/orders", "w.c.orders_copy")
    sql = loader.statement()
    assert "COPY INTO w.c.orders_copy" in sql and "FILEFORMAT = JSON" in sql
    assert "FORMAT_OPTIONS ('mergeSchema' = 'true')" in sql
    assert "'force'" not in sql
    assert "COPY_OPTIONS ('mergeSchema' = 'true', 'force' = 'true')" in loader.statement(force=True)
    assert loader.create_table_statement() == "CREATE TABLE IF NOT EXISTS w.c.orders_copy"


def test_auto_loader_options_and_progress():
    with pytest.raises(ValueError):
        AutoLoaderBronze(None, "s", "t", "c", evolution_mode="qualquer")
    al = AutoLoaderBronze(None, "s", "t", "c", evolution_mode="rescue")
    assert al.reader_options()["cloudFiles.schemaEvolutionMode"] == "rescue"
    assert al.reader_options()["cloudFiles.schemaLocation"] == "c"
    progress = [{"numInputRows": 3}, SimpleNamespace(numInputRows=4)]
    assert AutoLoaderBronze.rows_from_progress(progress) == 7


def test_rest_pagination_stops_on_empty_page():
    pages = {1: [{"id": 1}, {"id": 2}], 2: [{"id": 3}], 3: []}
    calls = []

    def fake_get(url, params, timeout):
        calls.append(params["_page"])
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: pages[params["_page"]])

    ing = RestPaginatedIngestor(None, "http://x", "t", http_get=fake_get)
    assert [r["id"] for r in ing.fetch_all()] == [1, 2, 3]
    assert calls == [1, 2, 3]


def test_job_tasks_contract(spark, config):
    assert set(TASKS) == {"gerar_lote", "bronze", "sem_dados", "alerta"}
    task = GerarLoteTask({"seed": "42", "frac": "0.02"}, spark=spark, config=config)
    assert task.run() is True
    assert task.run() is False  # mesmo seed: lote não é regravado

    with pytest.raises(RuntimeError, match="Falha forçada"):
        BronzeTask({"forcar_falha": "true"}, spark=spark, config=config).run()

    dev = BronzeTask({"schema": "cert_dev"}, spark=spark, config=config)
    assert dev.config.table("orders_bronze") == "spark_catalog.cert_dev.orders_bronze"
    assert dev.config.orders_path == config.orders_path


def test_from_widgets_reads_job_parameters(spark, config):
    store = {"seed": "77"}

    class FakeWidgets:
        def text(self, name, default):
            store.setdefault(name, default)

        def get(self, name):
            return store[name]

    task = GerarLoteTask.from_widgets(dbutils=SimpleNamespace(widgets=FakeWidgets()), spark=spark)
    assert task.params == {"seed": "77", "frac": "0.0005", "extra_col": "false", "force": "false"}
