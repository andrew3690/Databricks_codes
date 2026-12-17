# Labs — Databricks Certified Data Engineer Associate

Branch `labs/cert-data-engineer-associate`: os labs do guia de estudo (prova em 23/01/2027,
exam guide de agosto de 2026) implementados sobre a estrutura de classes deste repositório.
Tudo roda no **Databricks Free Edition** (serverless) e forma um único mini-lakehouse de pedidos
sobre `samples.tpch`: bronze → silver → gold → job → bundle → governança.

As classes originais (`BaseDataProcessorSpark`, `MetadataService`) **não foram alteradas**; os labs
as reaproveitam por herança.

## Arquitetura

```
BaseDataProcessorSpark (original)          MetadataService (original)
          ▲                                          ▲
          │ herda                                    │ herda
   OrderProcessor  ── regras bronze→silver    CertMetadataService ── buffer em workspace.cert
          ▲
          │ usa
┌─────────┴──────────────────────────────────────────────────────────────┐
│ contracts.Lab (ABC)            steps() → passos na ordem do guia       │
│   ├── Lab0Setup, Lab11DeltaUnityCatalog, ... Lab73MascaraFiltro        │
│   └── ConceptualLab            labs de interface/decisão (notes)       │
│ ingestion.Ingestor (ABC)       AutoLoaderBronze, CopyIntoLoader,       │
│                                RestPaginatedIngestor, JdbcIngestor     │
│ jobs.JobTask (ABC)             GerarLoteTask, BronzeTask, SemDados...  │
│ config.LabConfig               catálogo, schema, volume, caminhos      │
│ registry                       get_lab("2.3"), run_lab, catalog_rows   │
└────────────────────────────────────────────────────────────────────────┘
          ▲
          │ notebooks finos: 1 célula por passo
notebooks/<domínio>/lab_X_Y_*.py   notebooks/jobs/*.py   pipelines/   databricks.yml
```

**Contrato de um lab** (`cert_labs/contracts.py`):

```python
class Lab23AutoLoader(Lab):
    lab_id, title, domain, hours = "2.3", "Auto Loader e evolução de schema", 2, 2.5

    def steps(self):                 # ordem do guia
        return [self.primeira_execucao, self.preparar_rescue, ...]

    def primeira_execucao(self): ... # cada passo é um método público sem argumentos
```

* Interativo: cada célula do notebook chama um passo (`show(lab.primeira_execucao())`).
* Automatizado: `lab.run()` roda todos os passos e devolve um `LabResult` (`summary()`).
* Com `LabConfig(track_metadata=True)`, cada `run()` vai para o buffer do `CertMetadataService`.

**Contrato de uma task de job** (`cert_labs/jobs/tasks.py`): `parameters` (widgets com padrão),
`from_widgets(dbutils)` e `run()`. Os notebooks em `notebooks/jobs` têm 2 linhas de lógica.

## Estrutura

```
cert_labs/
  config.py  contracts.py  registry.py  runtime.py  tracking.py
  data/        generator.py (OrderBatchGenerator)  processor.py (OrderProcessor)
  ingestion/   base.py  auto_loader.py  copy_into.py  external.py
  jobs/        tasks.py
  labs/        d1_plataforma.py  d2_ingestao.py  d3_transformacao.py
               d4_d5_jobs_cicd.py  d6_troubleshooting.py  d7_governanca.py
notebooks/
  00_indice.py                       tabela de todos os labs + roteiros
  00_setup/ 01_plataforma/ 02_ingestao/ 03_transformacao/ 06_troubleshooting/ 07_governanca/
  jobs/                              tasks do job cert_orders (Python e SQL)
pipelines/cert_orders_sdp/           Lab 3.5 (SQL + Python, Spark Declarative Pipelines)
databricks.yml                       Lab 5.2 (bundle na raiz, leva o pacote junto)
.github/workflows/deploy.yml         Lab 5.3 (testes + validate no PR, deploy -t prod na main)
docs/                                respostas, comandos da véspera, YAML de referência do job
tests/                               testes locais com PySpark + Delta OSS
```

## Como usar no Databricks

1. **Settings > Linked accounts** → conecte o GitHub.
2. **Workspace > Create > Git folder** com este repositório e selecione a branch
   `labs/cert-data-engineer-associate`.
3. Abra `notebooks/00_indice` para ver a lista, depois rode na ordem começando por
   `notebooks/00_setup/lab_0_preparar_o_projeto`.

Os notebooks acham a raiz do repositório sozinhos (sobem pastas até encontrar `cert_labs`) e a
colocam no `sys.path`. Se você editar o pacote, rode **Detach & re-attach** (ou reinicie o Python)
para o notebook carregar a versão nova.

| Domínio | Peso | Labs | Onde |
|---|---|---|---|
| 3. Transformação e modelagem | 22% | 3.1–3.5 | `notebooks/03_transformacao`, `pipelines/` |
| 2. Ingestão e carga | 21% | 2.1–2.5 | `notebooks/02_ingestao` |
| 4. Lakeflow Jobs | 16% | 4.1–4.4 | `notebooks/jobs`, `docs/job_cert_orders_referencia.yml`, roteiro em `get_lab("4.x").describe()` |
| 7. Governança e segurança | 15% | 7.1–7.4 | `notebooks/07_governanca` |
| 5. CI/CD | 10% | 5.1–5.3 | `databricks.yml`, `.github/workflows/deploy.yml` |
| 6. Troubleshooting e otimização | 10% | 6.1–6.4 | `notebooks/06_troubleshooting` |
| 1. Plataforma e compute | 6% | 1.1–1.2 | `notebooks/01_plataforma` |

## Ajustes em relação ao guia original

* **Gerador idempotente:** `drop_batch(seed)` grava um marcador em `landing/_markers` e não
  regrava o mesmo seed (`force=True` regrava). Rodar uma célula ou o job duas vezes não duplica
  dados, e rodar o job com um seed repetido cai no ramo *false* do If/else do Lab 4.2.
* **Lab 2.3:** `writeStream` com `mergeSchema=true` (sem isso a tabela Delta recusa `o_channel`)
  e o stream `rescue` começa antes do lote 3.
* **Lab 3.1:** o lote do `MERGE` é uma temp view (5 updates + inserts do tpch), sem sujar o volume.
* **Checkpoints por schema** (`landing/_chk/<schema>/...`): o deploy `dev` do bundle (`cert_dev`)
  não disputa checkpoint com os labs em `cert`.
* **Lab 3.5:** a silver em Python fica no mesmo pipeline (limite de 1 pipeline ativo).
* **Lab 5.2:** `root_path` no target `prod`, exigido pelo modo production sem `run_as`.

## Testes locais

```bash
pip install -r requirements-dev.txt   # precisa de Java 17
pytest -q tests
```

Os testes trocam `samples.tpch` por temp views pequenas e o volume por uma pasta temporária, e
rodam de ponta a ponta os labs que o Delta OSS suporta (1.1, 3.1 com MERGE, 3.2, 3.3), além do
contrato de todos os 28 labs, do gerador, dos ingestores e das tasks do job. Auto Loader,
pipelines, jobs, Unity Catalog (grants, máscaras, ABAC) e system tables só rodam no Databricks.

## Estudo

* `docs/respostas_perguntas.md` — respostas das "Perguntas para fixar".
* `docs/comandos_vespera.md` — comandos, as 10 questões de exemplo e o checklist.
* Cronograma: labs 0–1.2 em 16–17/12, domínio 2 em 21–26/12, domínio 3 em 28/12–02/01,
  3.5 e jobs em 04–07/01, 5.1–5.2 em 09/01, 5.3/6.x/7.1–7.3 em 11–14/01, 7.4 e simulados em 16–18/01,
  revisão 19–21/01, prova sábado 23/01.
