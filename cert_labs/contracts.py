"""
Contratos dos labs.

Todo lab herda de ``Lab`` e cumpre o mesmo contrato:

* atributos de classe com a identidade do lab (``lab_id``, ``title``, ``domain``, ``hours``);
* ``steps()`` devolve os passos na ordem do guia, como métodos públicos sem argumentos;
* cada passo pode ser chamado sozinho numa célula de notebook (modo interativo) ou
  todos de uma vez com ``run()`` (modo automatizado, que devolve um ``LabResult``).

Labs que só têm leitura/decisão herdam de ``ConceptualLab``.
"""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable, ClassVar

from cert_labs.config import LabConfig
from cert_labs.runtime import get_dbutils, get_spark


@dataclass
class StepResult:
    name: str
    ok: bool
    seconds: float
    output: Any = None
    error: str | None = None


@dataclass
class LabResult:
    lab_id: str
    title: str
    steps: list[StepResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(s.ok for s in self.steps)

    def summary(self) -> str:
        lines = [f"Lab {self.lab_id} — {self.title}: {'OK' if self.ok else 'FALHOU'}"]
        for s in self.steps:
            status = "ok " if s.ok else "ERRO"
            extra = f"  -> {s.error}" if s.error else ""
            lines.append(f"  [{status}] {s.name} ({s.seconds:.1f}s){extra}")
        return "\n".join(lines)

    def as_metadata(self) -> dict:
        """Registro serializável em JSON para o ``MetadataService``."""
        return {
            "type": "lab_run",
            "table": self.lab_id,
            "title": self.title,
            "ok": self.ok,
            "steps": [{"name": s.name, "ok": s.ok, "seconds": round(s.seconds, 2), "error": s.error}
                      for s in self.steps],
        }


class Lab(ABC):
    """Contrato base de um lab."""

    lab_id: ClassVar[str] = ""
    title: ClassVar[str] = ""
    domain: ClassVar[int] = 0
    hours: ClassVar[float] = 0.0
    conceptual: ClassVar[bool] = False
    questions: ClassVar[tuple[str, ...]] = ()
    notes: ClassVar[str] = ""

    def __init__(self, spark=None, config: LabConfig | None = None, dbutils=None):
        self.spark = spark or get_spark()
        self.config = config or LabConfig()
        self.dbutils = dbutils if dbutils is not None else get_dbutils(self.spark)

    # --- contrato ------------------------------------------------------------
    @abstractmethod
    def steps(self) -> list[Callable[[], Any]]:
        """Passos do lab, na ordem do guia."""

    # --- execução ------------------------------------------------------------
    def run(self, stop_on_error: bool = True) -> LabResult:
        result = LabResult(self.lab_id, self.title)
        for step in self.steps():
            start = time.time()
            try:
                out = step()
                result.steps.append(StepResult(step.__name__, True, time.time() - start, out))
            except Exception as exc:  # noqa: BLE001 - o lab registra e decide se para
                result.steps.append(StepResult(step.__name__, False, time.time() - start,
                                               error=f"{type(exc).__name__}: {exc}"[:500]))
                if stop_on_error:
                    break
        self._track(result)
        return result

    # --- utilidades para as subclasses ---------------------------------------
    def sql(self, query: str):
        return self.spark.sql(query)

    def t(self, name: str) -> str:
        """Tabela do projeto totalmente qualificada."""
        return self.config.table(name)

    def describe(self) -> str:
        tag = " (conceitual)" if self.conceptual else ""
        parts = [f"Lab {self.lab_id} — {self.title}{tag} | domínio {self.domain} | {self.hours} h"]
        if self.notes:
            parts.append(self.notes.strip())
        if self.questions:
            parts.append("Perguntas para fixar:\n" + "\n".join(f"* {q}" for q in self.questions))
        return "\n\n".join(parts)

    def _track(self, result: LabResult) -> None:
        if not self.config.track_metadata:
            return
        from cert_labs.tracking import CertMetadataService

        CertMetadataService.configure(self.config)
        CertMetadataService.submit_metadata_for_async_write(result.as_metadata())


class ConceptualLab(Lab):
    """Lab só de estudo: sem passos executáveis, o conteúdo está em ``notes``."""

    conceptual: ClassVar[bool] = True

    def steps(self) -> list[Callable[[], Any]]:
        return []
