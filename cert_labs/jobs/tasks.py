"""
Tasks do job ``cert_orders`` (Domínio 4).

Contrato ``JobTask``: cada task declara seus parâmetros (com padrão) em ``parameters``,
é criada a partir dos widgets do notebook com ``from_widgets`` e executa com ``run``.
Os notebooks em ``notebooks/jobs`` só instanciam e chamam a task.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, ClassVar

from pyspark.sql import functions as F

from cert_labs.config import LabConfig
from cert_labs.data.generator import OrderBatchGenerator
from cert_labs.ingestion.auto_loader import AutoLoaderBronze
from cert_labs.runtime import get_dbutils, get_spark


class JobTask(ABC):
    task_key: ClassVar[str] = ""
    parameters: ClassVar[dict[str, str]] = {}

    def __init__(self, params: dict[str, str] | None = None, spark=None, dbutils=None,
                 config: LabConfig | None = None):
        explicit = params or {}
        self.params = {**self.parameters, **explicit}
        self.spark = spark or get_spark()
        self.dbutils = dbutils if dbutils is not None else get_dbutils(self.spark)
        base = config or LabConfig()
        # Só parâmetros passados de fato mudam o destino; os padrões não sobrescrevem o config.
        catalog, schema = explicit.get("catalog"), explicit.get("schema")
        if catalog:
            base = base.with_catalog(catalog)
        if schema:
            base = base.with_schema(schema)
        self.config = base

    @classmethod
    def from_widgets(cls, dbutils=None, spark=None) -> "JobTask":
        """Cria os widgets com os padrões e lê os valores (parâmetros do job chegam por aqui)."""
        spark = spark or get_spark()
        dbutils = dbutils or get_dbutils(spark)
        values = {}
        for name, default in cls.parameters.items():
            dbutils.widgets.text(name, default)
            values[name] = dbutils.widgets.get(name)
        return cls(values, spark=spark, dbutils=dbutils)

    @abstractmethod
    def run(self) -> Any:
        ...

    def _log(self, mensagem: str, **extra: str) -> None:
        """Registro simples em ``log_execucoes`` (usado por sem_dados e alerta)."""
        row = {"mensagem": mensagem, **extra}
        (self.spark.createDataFrame([row])
         .withColumn("registrado_em", F.current_timestamp())
         .write.mode("append").option("mergeSchema", "true")
         .saveAsTable(self.config.table("log_execucoes")))
        print(mensagem)


class GerarLoteTask(JobTask):
    """Task ``gerar_lote``: recebe ``seed`` via ``{{job.parameters.seed}}``."""

    task_key = "gerar_lote"
    parameters = {"seed": "100", "frac": "0.0005", "extra_col": "false", "force": "false"}

    def run(self) -> bool:
        return OrderBatchGenerator(self.spark, self.config).drop_batch(
            int(self.params["seed"]), frac=float(self.params["frac"]),
            extra_col=self.params["extra_col"] == "true", force=self.params["force"] == "true")


class BronzeTask(JobTask):
    """
    Task ``bronze``: Auto Loader do Lab 2.3 e publicação de ``linhas`` em ``taskValues``,
    lida pela task If/else com ``{{tasks.bronze.values.linhas}}``.
    """

    task_key = "bronze"
    parameters = {"catalog": "workspace", "schema": "cert", "landing": "", "forcar_falha": "false"}

    def run(self) -> int:
        if self.params["forcar_falha"] == "true":
            raise RuntimeError("Falha forçada para testar retries (Lab 4.2)")
        c = self.config
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c.namespace}")
        rows = AutoLoaderBronze(self.spark, self.params["landing"] or c.orders_path,
                                c.table("orders_bronze"), c.checkpoint("orders_bronze")).run()
        if self.dbutils is not None:
            self.dbutils.jobs.taskValues.set(key="linhas", value=rows)
        return rows


class SemDadosTask(JobTask):
    """Ramo *false* do If/else: só registra que o lote veio vazio."""

    task_key = "sem_dados"
    parameters = {}

    def run(self) -> None:
        self._log("sem dados")


class AlertaTask(JobTask):
    """Task com Run if = At least one failed."""

    task_key = "alerta"
    parameters = {"job_run_id": ""}

    def run(self) -> None:
        self._log("ALERTA: task falhou", job_run_id=self.params["job_run_id"])


TASKS: dict[str, type[JobTask]] = {t.task_key: t for t in (GerarLoteTask, BronzeTask, SemDadosTask, AlertaTask)}
