"""Lab 2.5 — fontes sem conector: REST paginado e JDBC com segredo."""

from __future__ import annotations

from typing import Any, Callable

from pyspark.sql import functions as F

from cert_labs.ingestion.base import Ingestor


class RestPaginatedIngestor(Ingestor):
    """
    ``requests.get`` paginado → DataFrame → ``append`` numa tabela bronze.
    A paginação segue o padrão ``?_page=N&_limit=M`` e para na primeira página vazia.
    """

    def __init__(self, spark, url: str, target_table: str, page_size: int = 20, max_pages: int = 10,
                 http_get: Callable[..., Any] | None = None):
        self.spark = spark
        self.url = url
        self.target_table = target_table
        self.page_size = page_size
        self.max_pages = max_pages
        if http_get is None:
            import requests

            http_get = requests.get
        self._get = http_get  # injetável, para testar sem rede

    def fetch_all(self) -> list[dict]:
        rows: list[dict] = []
        for page in range(1, self.max_pages + 1):
            resp = self._get(self.url, params={"_page": page, "_limit": self.page_size}, timeout=10)
            resp.raise_for_status()
            batch = resp.json()
            if not batch:
                break
            rows.extend(batch)
        return rows

    def run(self) -> int:
        rows = self.fetch_all()
        if not rows:
            return 0
        (self.spark.createDataFrame(rows)
         .withColumn("_ingest_ts", F.current_timestamp())
         .withColumn("_source", F.lit(self.url))
         .write.mode("append").saveAsTable(self.target_table))
        return len(rows)


class JdbcIngestor(Ingestor):
    """
    ``spark.read.format("jdbc")`` com usuário e senha vindos de ``dbutils.secrets.get``.
    Nunca coloque credenciais no código: elas ficam num secret scope.
    """

    def __init__(self, spark, dbutils, url: str, dbtable: str, target_table: str,
                 secret_scope: str = "cert", user_key: str = "jdbc_user",
                 password_key: str = "jdbc_password", partition: dict | None = None):
        self.spark = spark
        self.dbutils = dbutils
        self.url = url
        self.dbtable = dbtable
        self.target_table = target_table
        self.secret_scope = secret_scope
        self.user_key = user_key
        self.password_key = password_key
        self.partition = partition or {}

    def options(self) -> dict[str, Any]:
        opts = {
            "url": self.url,
            "dbtable": self.dbtable,
            "user": self.dbutils.secrets.get(self.secret_scope, self.user_key),
            "password": self.dbutils.secrets.get(self.secret_scope, self.password_key),
            "fetchsize": 10000,
        }
        # leitura paralela por faixa: partitionColumn, lowerBound, upperBound, numPartitions
        opts.update(self.partition)
        return opts

    def run(self) -> int:
        df = self.spark.read.format("jdbc").options(**self.options()).load()
        df.write.mode("append").saveAsTable(self.target_table)
        return df.count()
