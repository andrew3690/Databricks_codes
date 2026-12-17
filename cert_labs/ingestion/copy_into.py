"""Lab 2.2 — COPY INTO idempotente."""

from __future__ import annotations

from cert_labs.ingestion.base import Ingestor


class CopyIntoLoader(Ingestor):
    """Monta e executa ``COPY INTO``; arquivos já carregados ficam registrados e não entram de novo."""

    def __init__(self, spark, source_path: str, target_table: str, file_format: str = "JSON",
                 merge_schema: bool = True):
        self.spark = spark
        self.source_path = source_path
        self.target_table = target_table
        self.file_format = file_format.upper()
        self.merge_schema = merge_schema

    def create_table_statement(self) -> str:
        # Tabela sem colunas: o schema vem do primeiro COPY INTO com mergeSchema
        return f"CREATE TABLE IF NOT EXISTS {self.target_table}"

    def statement(self, force: bool = False) -> str:
        fmt_opts = "FORMAT_OPTIONS ('mergeSchema' = 'true')" if self.merge_schema else ""
        copy = []
        if self.merge_schema:
            copy.append("'mergeSchema' = 'true'")
        if force:
            copy.append("'force' = 'true'")
        copy_opts = f"COPY_OPTIONS ({', '.join(copy)})" if copy else ""
        return "\n".join(line for line in (
            f"COPY INTO {self.target_table}",
            f"FROM '{self.source_path}'",
            f"FILEFORMAT = {self.file_format}",
            fmt_opts,
            copy_opts,
        ) if line)

    def create_table(self):
        return self.spark.sql(self.create_table_statement())

    def run(self, force: bool = False):
        """Executa e devolve o DataFrame de métricas (``num_affected_rows``...)."""
        return self.spark.sql(self.statement(force=force))
