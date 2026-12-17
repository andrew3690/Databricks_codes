import inspect

import pytest

from cert_labs.config import LabConfig
from cert_labs.contracts import ConceptualLab, Lab
from cert_labs.registry import REGISTRY, catalog_rows, get_lab

PDF_LAB_IDS = ["0", "1.1", "1.2", "2.1", "2.2", "2.3", "2.4", "2.5", "3.1", "3.2", "3.3", "3.4", "3.5",
               "4.1", "4.2", "4.3", "4.4", "5.1", "5.2", "5.3", "6.1", "6.2", "6.3", "6.4",
               "7.1", "7.2", "7.3", "7.4"]


class _Demo(Lab):
    lab_id, title, domain = "x", "demo", 0

    def steps(self):
        return [self.ok, self.quebra, self.depois]

    def ok(self):
        return 1

    def quebra(self):
        raise ValueError("boom")

    def depois(self):
        return 2


def test_lab_is_abstract():
    with pytest.raises(TypeError):
        Lab(spark=object())


def test_run_stops_on_first_error(spark):
    result = _Demo(spark=spark).run()
    assert [s.name for s in result.steps] == ["ok", "quebra"]
    assert not result.ok
    assert "ValueError: boom" in result.steps[1].error
    assert "FALHOU" in result.summary()


def test_run_can_continue_after_error(spark):
    result = _Demo(spark=spark).run(stop_on_error=False)
    assert [s.output for s in result.steps] == [1, None, 2]
    assert result.as_metadata()["steps"][1]["ok"] is False


def test_registry_covers_every_lab_of_the_pdf():
    assert list(REGISTRY) == PDF_LAB_IDS
    assert len(catalog_rows()) == len(PDF_LAB_IDS)


@pytest.mark.parametrize("lab_id", PDF_LAB_IDS)
def test_every_lab_honours_the_contract(spark, lab_id):
    lab = get_lab(lab_id, spark=spark, config=LabConfig())
    assert lab.title and lab.hours > 0
    steps = lab.steps()
    if lab.conceptual:
        assert lab.notes, f"lab conceitual {lab_id} sem roteiro"
    else:
        assert steps, f"lab {lab_id} sem passos"
    if type(lab).steps is ConceptualLab.steps:
        assert steps == []
    for step in steps:
        assert inspect.ismethod(step) and step.__self__ is lab
        required = [p for p in inspect.signature(step).parameters.values()
                    if p.default is inspect.Parameter.empty]
        assert not required, f"{lab_id}.{step.__name__} exige argumentos"
    assert lab.title in lab.describe()


def test_unknown_lab_message():
    with pytest.raises(KeyError, match="Disponíveis"):
        get_lab("9.9")


def test_config_paths():
    c = LabConfig()
    assert c.table("x") == "workspace.cert.x"
    assert c.orders_path == "/Volumes/workspace/cert/landing/orders"
    assert c.source("orders") == "samples.tpch.orders"
    dev = c.with_schema("cert_dev")
    # o volume continua em workspace.cert; só tabelas e checkpoints mudam
    assert dev.orders_path == c.orders_path
    assert dev.table("orders_bronze") == "workspace.cert_dev.orders_bronze"
    assert dev.checkpoint("orders_bronze") != c.checkpoint("orders_bronze")


def test_metadata_service_subclass_points_to_lab_schema():
    from cert_labs.tracking import CertMetadataService
    from metadata_service import MetadataService

    CertMetadataService.configure(LabConfig(schema="cert_dev"))
    assert CertMetadataService._buffer_table_name == "workspace.cert_dev.metadata_buffer_queue"
    assert MetadataService._buffer_table_name == "main.governance_test_db.metadata_buffer_queue"
    assert issubclass(CertMetadataService, MetadataService)
