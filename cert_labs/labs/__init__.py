from cert_labs.labs.d1_plataforma import Lab0Setup, Lab11DeltaUnityCatalog, Lab12EscolherCompute
from cert_labs.labs.d2_ingestao import (Lab21ReadFiles, Lab22CopyInto, Lab23AutoLoader, Lab24JsonAninhado,
                                        Lab25JdbcRest)
from cert_labs.labs.d3_transformacao import (Lab31BronzeSilver, Lab32JoinsUnions, Lab33Agregacoes,
                                             Lab34ParametrosSpark, Lab35PipelineApoio)
from cert_labs.labs.d4_d5_jobs_cicd import (Lab41JobDoProjeto, Lab42RetriesTimeoutCondicionais, Lab43Gatilhos,
                                            Lab44EscolherGatilho, Lab51GitFolders, Lab52Bundle, Lab53BundleCI)
from cert_labs.labs.d6_troubleshooting import (Lab61Historico, Lab62Skew, Lab63LiquidClustering,
                                               Lab64DiagnosticarFalhas)
from cert_labs.labs.d7_governanca import Lab71GerenciadasExternas, Lab72Grants, Lab73MascaraFiltro, Lab74Abac

ALL_LABS = (
    Lab0Setup, Lab11DeltaUnityCatalog, Lab12EscolherCompute,
    Lab21ReadFiles, Lab22CopyInto, Lab23AutoLoader, Lab24JsonAninhado, Lab25JdbcRest,
    Lab31BronzeSilver, Lab32JoinsUnions, Lab33Agregacoes, Lab34ParametrosSpark, Lab35PipelineApoio,
    Lab41JobDoProjeto, Lab42RetriesTimeoutCondicionais, Lab43Gatilhos, Lab44EscolherGatilho,
    Lab51GitFolders, Lab52Bundle, Lab53BundleCI,
    Lab61Historico, Lab62Skew, Lab63LiquidClustering, Lab64DiagnosticarFalhas,
    Lab71GerenciadasExternas, Lab72Grants, Lab73MascaraFiltro, Lab74Abac,
)

__all__ = [cls.__name__ for cls in ALL_LABS] + ["ALL_LABS"]
