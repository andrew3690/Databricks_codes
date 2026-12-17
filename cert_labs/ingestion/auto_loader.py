"""Lab 2.3 / task ``bronze`` — Auto Loader com ``availableNow``."""

from __future__ import annotations

from typing import Iterable

from cert_labs.ingestion.base import Ingestor

EVOLUTION_MODES = ("addNewColumns", "rescue", "failOnNewColumns", "none")


class AutoLoaderBronze(Ingestor):
    """
    Lê ``source_path`` com ``cloudFiles`` e grava em ``target_table`` (Delta), processando o que
    existe e parando (no serverless só ``availableNow`` e ``once`` funcionam).

    ``mergeSchema`` no ``writeStream`` é ligado para a tabela de destino aceitar a coluna nova
    depois que o Auto Loader evolui o schema (o PDF não traz essa opção).
    """

    def __init__(self, spark, source_path: str, target_table: str, checkpoint: str,
                 file_format: str = "json", evolution_mode: str | None = None,
                 infer_column_types: bool = True):
        if evolution_mode is not None and evolution_mode not in EVOLUTION_MODES:
            raise ValueError(f"evolution_mode deve ser um de {EVOLUTION_MODES}")
        self.spark = spark
        self.source_path = source_path
        self.target_table = target_table
        self.checkpoint = checkpoint
        self.file_format = file_format
        self.evolution_mode = evolution_mode
        self.infer_column_types = infer_column_types

    def reader_options(self) -> dict[str, str]:
        opts = {
            "cloudFiles.format": self.file_format,
            "cloudFiles.schemaLocation": self.checkpoint,
            "cloudFiles.inferColumnTypes": str(self.infer_column_types).lower(),
        }
        if self.evolution_mode:
            opts["cloudFiles.schemaEvolutionMode"] = self.evolution_mode
        return opts

    def run(self) -> int:
        """Roda o stream até o fim e devolve quantas linhas novas entraram."""
        q = (self.spark.readStream.format("cloudFiles")
             .options(**self.reader_options())
             .load(self.source_path)
             .writeStream
             .option("checkpointLocation", self.checkpoint)
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(self.target_table))
        q.awaitTermination()
        rows = self.rows_from_progress(q.recentProgress)
        print(f"{self.target_table}: {rows} linhas novas")
        return rows

    @staticmethod
    def rows_from_progress(progress: Iterable) -> int:
        """Soma ``numInputRows``; o progresso pode vir como dict ou objeto, conforme o runtime."""
        return int(sum(p["numInputRows"] if isinstance(p, dict) else p.numInputRows
                       for p in progress))
