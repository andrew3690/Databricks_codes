"""
Domínios 4 (Lakeflow Jobs, 16%) e 5 (CI/CD, 10%).

Esses labs são feitos na interface e no terminal; as classes guardam o roteiro (``notes``) para
o índice e para ``describe()``. O código que roda dentro do job está em ``cert_labs.jobs``.
"""

from __future__ import annotations

from cert_labs.contracts import ConceptualLab


class Lab41JobDoProjeto(ConceptualLab):
    lab_id = "4.1"
    title = "O job do projeto"
    domain = 4
    hours = 2.0
    notes = """
Jobs & Pipelines > Create > Job ``cert_orders``, tasks em serverless, parâmetros de job
``seed`` (padrão 100) e ``frac`` (padrão 0.0005):

1. ``gerar_lote``: notebook ``notebooks/jobs/gerar_lote`` com ``seed = {{job.parameters.seed}}``.
2. ``bronze``: notebook ``notebooks/jobs/bronze``, depende de ``gerar_lote``.
3. ``pipeline``: pipeline do Lab 3.5, depende de ``bronze``.
4. ``checagem``: notebook SQL ``notebooks/jobs/checagem``, depende de ``pipeline``.
5. ``dashboard`` (opcional) sobre ``receita_mensal``.

Rode, abra o grafo de tasks e confira tempo e status. Referência: ``docs/job_cert_orders_referencia.yml``.
"""


class Lab42RetriesTimeoutCondicionais(ConceptualLab):
    lab_id = "4.2"
    title = "Retries, timeout e condicionais"
    domain = 4
    hours = 2.0
    notes = """
1. ``bronze``: 2 retries, intervalo mínimo de 1 min; force a falha com ``forcar_falha = true``.
2. ``checagem``: timeout de 30 s; aponte para ``notebooks/jobs/checagem_pesada`` e veja *Timed Out*.
3. ``BronzeTask`` já publica ``dbutils.jobs.taskValues.set("linhas", n)``.
4. If/else ``tem_dados``: ``{{tasks.bronze.values.linhas}} > 0`` → true: ``pipeline``; false: ``notebooks/jobs/sem_dados``.
   Como o gerador é idempotente, rodar o job de novo com o mesmo ``seed`` cai no ramo false.
5. Run if: All succeeded, At least one failed, All done, None failed. Task ``alerta`` com At least one failed.
6. For each ``[10, 11, 12]`` rodando ``gerar_lote`` com ``seed = {{input}}`` (máx. 5 tasks simultâneas).
"""


class Lab43Gatilhos(ConceptualLab):
    lab_id = "4.3"
    title = "Gatilhos"
    domain = 4
    hours = 1.5
    notes = """
1. Agendado: cron diário, depois pause.
2. Chegada de arquivo em ``/Volumes/workspace/cert/landing/orders/``; grave ``drop_batch(5)`` e veja disparar.
3. Atualização de tabela: job ``cert_relatorio`` (``notebooks/jobs/relatorio``) quando ``orders_silver_sdp`` mudar.
4. Remova os gatilhos ao final para não gastar a cota.
"""


class Lab44EscolherGatilho(ConceptualLab):
    lab_id = "4.4"
    title = "Escolher o gatilho certo"
    domain = 4
    hours = 0.5
    notes = """
| Situação | Gatilho |
|---|---|
| Relatório que precisa estar pronto todo dia às 7h | Agendado (cron) |
| Arquivos chegam em horários imprevisíveis | Chegada de arquivo |
| Job que depende de outra tabela ser atualizada | Atualização de tabela |
| Dados precisam ser processados o tempo todo | Contínuo |
"""
    questions = ("Qual a diferença entre retry e timeout?",
                 "Por que um gatilho baseado em dados evita jobs rodando sem nada para processar?")


class Lab51GitFolders(ConceptualLab):
    lab_id = "5.1"
    title = "Git folders"
    domain = 5
    hours = 1.0
    notes = """
1. Conecte o GitHub em Settings > Linked accounts.
2. Workspace > Create > Git folder com a URL deste repositório (branch dos labs).
3. Crie ``feature/silver``, altere ``notebooks/03_transformacao/lab_3_1_bronze_silver``, commit & push pela interface.
4. Abra o PR no GitHub, faça o merge e dê Pull na branch de destino dentro do Databricks.
"""


class Lab52Bundle(ConceptualLab):
    lab_id = "5.2"
    title = "O bundle do projeto"
    domain = 5
    hours = 2.0
    notes = """
``databricks.yml`` na raiz do repositório. No Web terminal do Git folder ou no CLI do PC:

    databricks bundle validate -t dev
    databricks bundle deploy -t dev
    databricks bundle run -t dev cert_orders
    databricks bundle deploy -t dev --var="schema=cert_teste"   # ou BUNDLE_VAR_schema=cert_teste
    databricks bundle deploy -t prod
    databricks bundle destroy -t dev

Veja o prefixo ``[dev <usuário>]`` do modo development e anote os avisos do modo production.
"""
    questions = ("Qual a diferença entre mode: development e mode: production?",
                 "Onde ficam os valores específicos de cada ambiente?",
                 "Por que segredo nunca vai escrito no databricks.yml?")


class Lab53BundleCI(ConceptualLab):
    lab_id = "5.3"
    title = "O bundle em um pipeline de CI (opcional)"
    domain = 5
    hours = 1.0
    notes = """
``.github/workflows/deploy.yml``: ``databricks bundle validate`` em todo PR e
``databricks bundle deploy -t prod`` no push para main. Secrets ``DATABRICKS_HOST`` e
``DATABRICKS_TOKEN`` no GitHub.
"""
