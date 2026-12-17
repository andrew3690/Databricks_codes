"""Domínio 2 — Ingestão e carga (21%)."""

from __future__ import annotations

from pyspark.sql import functions as F

from cert_labs.contracts import ConceptualLab, Lab
from cert_labs.data.generator import OrderBatchGenerator
from cert_labs.data.processor import OrderProcessor
from cert_labs.ingestion import AutoLoaderBronze, CopyIntoLoader, RestPaginatedIngestor


class Lab21ReadFiles(Lab):
    lab_id = "2.1"
    title = "Arquivo local e read_files"
    domain = 2
    hours = 1.0
    notes = ("Passo 1 é na interface: New > Add or upload data > Create or modify table, schema "
             "workspace.cert, revise os tipos sugeridos antes de criar.")

    def steps(self):
        return [self.preview, self.tipos_inferidos, self.criar_customers_bronze]

    @property
    def read_files_sql(self) -> str:
        return f"read_files('{self.config.customers_path}', format => 'csv', header => true)"

    def preview(self):
        return self.sql(f"SELECT * FROM {self.read_files_sql} LIMIT 10")

    def tipos_inferidos(self):
        return self.sql(f"DESCRIBE QUERY SELECT * FROM {self.read_files_sql}")

    def criar_customers_bronze(self) -> int:
        self.sql(f"CREATE OR REPLACE TABLE {self.t('customers_bronze')} AS "
                 f"SELECT * FROM {self.read_files_sql}")
        return self.spark.table(self.t("customers_bronze")).count()


class Lab22CopyInto(Lab):
    lab_id = "2.2"
    title = "COPY INTO idempotente"
    domain = 2
    hours = 1.5
    questions = ("Por que a tabela pode ser criada sem colunas?",
                 "Quando COPY INTO deixa de ser a melhor escolha?")

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.loader = CopyIntoLoader(self.spark, self.config.orders_path, self.t("orders_copy"))

    def steps(self):
        return [self.criar_tabela, self.primeira_carga, self.segunda_carga_sem_novidade,
                self.novo_lote, self.carga_do_lote_novo, self.forcar_recarga, self.duplicatas]

    def criar_tabela(self):
        return self.loader.create_table()

    def primeira_carga(self):
        return self.loader.run()

    def segunda_carga_sem_novidade(self):
        """Deve mostrar num_affected_rows = 0."""
        return self.loader.run()

    def novo_lote(self) -> bool:
        return OrderBatchGenerator(self.spark, self.config).drop_batch(2)

    def carga_do_lote_novo(self):
        return self.loader.run()

    def forcar_recarga(self):
        """``force = true`` ignora o registro de arquivos e gera duplicatas."""
        return self.loader.run(force=True)

    def duplicatas(self):
        return (self.spark.table(self.t("orders_copy")).groupBy("o_orderkey").count()
                .where("count > 1").orderBy(F.desc("count")))


class Lab23AutoLoader(Lab):
    lab_id = "2.3"
    title = "Auto Loader e evolução de schema"
    domain = 2
    hours = 2.5
    notes = """
O stream em modo ``rescue`` é iniciado antes do lote 3: se começasse depois, a inferência inicial
já veria ``o_channel`` e nada iria para ``_rescued_data``.

| Modo | Coluna nova chega | O stream |
|---|---|---|
| addNewColumns (padrão sem schema fixo) | Entra no schema | Falha uma vez, passa ao reiniciar |
| rescue | Vai para _rescued_data | Não falha; schema não muda |
| failOnNewColumns | Não entra | Falha até você mudar o schema ou os arquivos |
| none (padrão com schema fornecido) | Ignorada | Não falha |
"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.padrao = AutoLoaderBronze(self.spark, self.config.orders_path, self.t("orders_bronze"),
                                       self.config.checkpoint("orders_bronze"))
        self.rescue = AutoLoaderBronze(self.spark, self.config.orders_path,
                                       self.t("orders_bronze_rescue"),
                                       self.config.checkpoint("orders_bronze_rescue"),
                                       evolution_mode="rescue")

    def steps(self):
        return [self.primeira_execucao, self.preparar_rescue, self.lote_com_coluna_nova,
                self.execucao_que_falha, self.execucao_apos_evolucao, self.execucao_rescue]

    def primeira_execucao(self) -> int:
        self.padrao.run()
        return self.spark.table(self.padrao.target_table).count()

    def preparar_rescue(self) -> int:
        return self.rescue.run()

    def lote_com_coluna_nova(self) -> bool:
        return OrderBatchGenerator(self.spark, self.config).drop_batch(3, extra_col=True)

    def execucao_que_falha(self) -> str:
        """No addNewColumns o stream falha uma vez e atualiza o schema. Anote a mensagem."""
        try:
            self.padrao.run()
            return "Não falhou (o schema já estava atualizado de uma execução anterior)."
        except Exception as exc:  # noqa: BLE001 - a falha é o objetivo do passo
            return f"Falhou como esperado: {str(exc)[:800]}"

    def execucao_apos_evolucao(self):
        self.padrao.run()
        return self.spark.table(self.padrao.target_table).groupBy("o_channel").count()

    def execucao_rescue(self):
        self.rescue.run()
        return (self.spark.table(self.rescue.target_table)
                .where("_rescued_data IS NOT NULL").select("o_orderkey", "_rescued_data").limit(10))


class Lab24JsonAninhado(Lab):
    lab_id = "2.4"
    title = "JSON aninhado"
    domain = 2
    hours = 1.5

    def steps(self):
        return [self.explode_python, self.conferir_contagem, self.explode_sql_lateral_view,
                self.explode_sql_select, self.schema_de_exemplo, self.from_json,
                self.acesso_por_caminho]

    def explode_python(self) -> str:
        items = OrderProcessor.explode_items(self.spark.table(self.t("orders_bronze")))
        items.write.mode("overwrite").saveAsTable(self.t("order_items_bronze"))
        return self.t("order_items_bronze")

    def conferir_contagem(self) -> dict:
        return {"pedidos": self.spark.table(self.t("orders_bronze")).select("o_orderkey").distinct().count(),
                "linhas_de_item": self.spark.table(self.t("order_items_bronze")).count()}

    def explode_sql_lateral_view(self):
        return self.sql(f"SELECT o_orderkey, item.* FROM {self.t('orders_bronze')} "
                        "LATERAL VIEW explode(items) t AS item LIMIT 20")

    def explode_sql_select(self):
        return self.sql(f"SELECT o_orderkey, explode(items) AS item FROM {self.t('orders_bronze')} LIMIT 20")

    def _raw(self):
        raw = self.spark.read.text(self.config.orders_path).withColumnRenamed("value", "raw")
        raw.createOrReplaceTempView("orders_raw")
        return raw

    def schema_de_exemplo(self) -> str:
        """``schema_of_json`` precisa de literal: usamos uma linha de exemplo."""
        amostra = self._raw().first()["raw"]
        return self.spark.range(1).select(F.schema_of_json(F.lit(amostra)).alias("s")).first()["s"]

    def from_json(self):
        ddl = self.schema_de_exemplo()
        return self._raw().select(F.from_json("raw", ddl).alias("j")).select("j.*")

    def acesso_por_caminho(self):
        self._raw()
        return self.sql("""
            SELECT raw:o_orderkey                  AS chave,
                   raw:o_totalprice::decimal(18,2) AS preco,
                   raw:items[0].l_partkey          AS primeira_peca,
                   raw:items[*].l_quantity         AS todas_as_qtds
            FROM orders_raw LIMIT 10""")


class Lab25JdbcRest(ConceptualLab):
    lab_id = "2.5"
    title = "JDBC, REST e a escolha da ferramenta"
    domain = 2
    hours = 1.5
    notes = """
Use ``RestPaginatedIngestor`` (pode ser bloqueado pela internet restrita do Free Edition) e estude
``JdbcIngestor`` (usuário e senha via ``dbutils.secrets.get``).

| Situação | Ferramenta |
|---|---|
| Muitos arquivos chegando sem parar em storage, schema mudando | Auto Loader |
| Carga incremental simples de alguns milhares de arquivos, em SQL | COPY INTO |
| SaaS ou banco corporativo (Salesforce, SQL Server) com CDC | Lakeflow Connect, conector gerenciado |
| Arquivo pequeno vindo do computador | Upload de arquivo local |
| Fonte sem conector, via API | Notebook com cliente REST ou JDBC, orquestrado por um job |
| Ferramenta de terceiros já usada pela empresa | Conector de parceiro (Partner Connect) |
"""
    API_URL = "https://jsonplaceholder.typicode.com/posts"

    def steps(self):
        return [self.ingerir_rest]

    def ingerir_rest(self):
        try:
            return RestPaginatedIngestor(self.spark, self.API_URL, self.t("api_posts_bronze")).run()
        except Exception as exc:  # noqa: BLE001 - bloqueio é esperado no Free Edition
            return f"Chamada REST bloqueada/falhou (esperado no Free Edition): {exc}"
