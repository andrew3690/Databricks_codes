"""Contrato comum dos ingestores do Domínio 2."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class Ingestor(ABC):
    """Todo ingestor sabe carregar dados num destino e devolver o que carregou."""

    target_table: str

    @abstractmethod
    def run(self) -> Any:
        """Executa a carga e devolve métricas (linhas carregadas ou DataFrame de métricas)."""
