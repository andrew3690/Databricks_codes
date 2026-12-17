"""Índice dos labs: localizar, instanciar e listar por id (``"2.3"``)."""

from __future__ import annotations

from cert_labs.config import LabConfig
from cert_labs.contracts import Lab, LabResult
from cert_labs.labs import ALL_LABS

REGISTRY: dict[str, type[Lab]] = {cls.lab_id: cls for cls in ALL_LABS}

DOMAINS = {
    0: ("Preparação", 0),
    1: ("Plataforma e compute", 6),
    2: ("Ingestão e carga", 21),
    3: ("Transformação e modelagem", 22),
    4: ("Lakeflow Jobs", 16),
    5: ("CI/CD", 10),
    6: ("Troubleshooting e otimização", 10),
    7: ("Governança e segurança", 15),
}


def get_lab(lab_id: str, spark=None, config: LabConfig | None = None, **kwargs) -> Lab:
    try:
        cls = REGISTRY[lab_id]
    except KeyError:
        raise KeyError(f"Lab '{lab_id}' não existe. Disponíveis: {', '.join(REGISTRY)}") from None
    return cls(spark=spark, config=config, **kwargs)


def run_lab(lab_id: str, spark=None, config: LabConfig | None = None, **kwargs) -> LabResult:
    result = get_lab(lab_id, spark=spark, config=config, **kwargs).run()
    print(result.summary())
    return result


def catalog_rows() -> list[dict]:
    """Uma linha por lab, para exibir no índice."""
    return [{"lab": cls.lab_id, "titulo": cls.title, "dominio": cls.domain,
             "nome_dominio": DOMAINS[cls.domain][0], "peso_pct": DOMAINS[cls.domain][1],
             "horas": cls.hours, "conceitual": cls.conceptual, "classe": cls.__name__}
            for cls in ALL_LABS]
