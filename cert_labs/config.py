"""Configuração única do projeto de labs (catálogo, schema, volume e caminhos)."""

from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class LabConfig:
    """
    Contrato de configuração compartilhado por todos os labs e tasks.

    Parâmetros:
    - catalog: catálogo do Unity Catalog onde as tabelas são criadas.
    - schema: schema das tabelas (o bundle do Lab 5.2 troca para ``cert_dev``).
    - volume_schema: schema onde vive o volume de pouso (fica em ``cert`` mesmo no bundle).
    - volume: nome do volume de pouso.
    - source_prefix: prefixo das tabelas de origem (``samples.tpch``). Vazio nos testes locais.
    - landing_root: sobrescreve o caminho do volume (usado nos testes locais).
    - track_metadata: se True, cada execução de lab é registrada via ``MetadataService``.
    """

    catalog: str = "workspace"
    schema: str = "cert"
    volume_schema: str = "cert"
    volume: str = "landing"
    source_prefix: str = "samples.tpch"
    landing_root: str | None = None
    track_metadata: bool = False

    # --- nomes -------------------------------------------------------------
    @property
    def namespace(self) -> str:
        return f"{self.catalog}.{self.schema}"

    def table(self, name: str) -> str:
        """Nome totalmente qualificado de uma tabela do projeto."""
        return f"{self.namespace}.{name}"

    def source(self, name: str) -> str:
        """Tabela de origem (ex.: ``samples.tpch.orders``)."""
        return f"{self.source_prefix}.{name}" if self.source_prefix else name

    # --- caminhos ----------------------------------------------------------
    @property
    def landing(self) -> str:
        return self.landing_root or f"/Volumes/{self.catalog}/{self.volume_schema}/{self.volume}"

    @property
    def orders_path(self) -> str:
        return f"{self.landing}/orders"

    @property
    def customers_path(self) -> str:
        return f"{self.landing}/customers"

    @property
    def markers_path(self) -> str:
        return f"{self.landing}/_markers"

    def checkpoint(self, name: str) -> str:
        """Checkpoint/schemaLocation por schema de destino, para dev e prod não se misturarem."""
        return f"{self.landing}/_chk/{self.schema}/{name}"

    # --- variações ---------------------------------------------------------
    def with_schema(self, schema: str) -> "LabConfig":
        return replace(self, schema=schema)

    def with_catalog(self, catalog: str) -> "LabConfig":
        return replace(self, catalog=catalog)
