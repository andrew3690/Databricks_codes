"""Registro das execuções dos labs reaproveitando o ``MetadataService`` do repositório."""

from __future__ import annotations

from metadata_service import MetadataService

from cert_labs.config import LabConfig


class CertMetadataService(MetadataService):
    """
    Mesmo contrato do ``MetadataService`` (buffer Delta de metadados), apontando para o
    schema dos labs. O original usa ``main.governance_test_db``, que não existe no Free Edition.
    """

    _buffer_table_name = "workspace.cert.metadata_buffer_queue"
    _spark = None  # sessão própria da subclasse, para a tabela de buffer ser criada aqui

    @classmethod
    def configure(cls, config: LabConfig) -> None:
        table = config.table("metadata_buffer_queue")
        if table != cls._buffer_table_name:
            cls._buffer_table_name = table
            cls._spark = None  # força recriar a tabela de buffer no novo destino
