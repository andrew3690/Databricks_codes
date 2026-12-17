"""
cert_labs — labs da prova Databricks Data Engineer Associate, orientados a contratos.

Camadas:
* ``config``     — ``LabConfig`` (catálogo, schema, volume, caminhos)
* ``contracts``  — ``Lab`` / ``ConceptualLab`` / ``LabResult``
* ``data``       — ``OrderBatchGenerator`` e ``OrderProcessor`` (herda ``BaseDataProcessorSpark``)
* ``ingestion``  — ``Ingestor``: Auto Loader, COPY INTO, REST, JDBC
* ``jobs``       — ``JobTask``: tasks do job ``cert_orders``
* ``labs``       — um módulo por domínio da prova
* ``registry``   — ``get_lab("2.3")``, ``run_lab("2.3")``, ``catalog_rows()``
* ``tracking``   — ``CertMetadataService`` (herda ``MetadataService``)
"""

from cert_labs.config import LabConfig
from cert_labs.contracts import ConceptualLab, Lab, LabResult, StepResult

__all__ = ["LabConfig", "Lab", "ConceptualLab", "LabResult", "StepResult"]
