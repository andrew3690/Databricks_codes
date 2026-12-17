"""Domínio 6 — Troubleshooting e otimização (10%)."""

from __future__ import annotations

from pyspark.sql import functions as F

from cert_labs.contracts import ConceptualLab, Lab
from cert_labs.data.processor import OrderProcessor


class Lab61Historico(Lab):
    lab_id = "6.1"
    title = "Histórico de execuções"
    domain = 6
    hours = 1.0
    notes = ("Compare na aba Runs a execução de frac=0.005 com a média e ache a task responsável. "
             "No pipeline do Lab 3.5, veja status, tempo por tabela e registros descartados.")

    EXECUCOES = ({"seed": "20"}, {"seed": "21"}, {"seed": "22", "frac": "0.005"},
                 {"seed": "23"}, {"seed": "24"})

    def steps(self):
        return [self.rodar_job_cinco_vezes, self.taxa_falha_e_duracao, self.execucoes_fora_do_padrao]

    def rodar_job_cinco_vezes(self, job_name: str = "cert_orders") -> list[dict]:
        """Uma execução por vez pelo SDK (o Free Edition limita tasks simultâneas)."""
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        job_id = next(j.job_id for j in w.jobs.list(name=job_name))
        resultado = []
        for params in self.EXECUCOES:
            run = w.jobs.run_now(job_id=job_id, job_parameters=params).result()
            resultado.append({"params": params, "estado": str(run.state.result_state),
                              "segundos": (run.end_time - run.start_time) / 1000,
                              "url": run.run_page_url})
        return resultado

    _RUNS_CTE = """
        WITH runs AS (
          SELECT job_id, run_id,
                 min(period_start_time) AS inicio, max(period_end_time) AS fim,
                 max_by(result_state, period_end_time) AS resultado
          FROM system.lakeflow.job_run_timeline
          WHERE period_start_time >= current_date() - INTERVAL 30 DAYS
          GROUP BY ALL)"""

    def taxa_falha_e_duracao(self):
        return self.sql(self._RUNS_CTE + """,
        nomes AS (SELECT job_id, max_by(name, change_time) AS nome FROM system.lakeflow.jobs GROUP BY job_id)
        SELECT n.nome, r.job_id, count(*) AS execucoes,
               round(avg(timestampdiff(SECOND, inicio, fim)), 1) AS duracao_media_s,
               round(100 * count_if(resultado IN ('FAILED', 'ERROR', 'TIMED_OUT')) / count(*), 1) AS taxa_falha_pct
        FROM runs r LEFT JOIN nomes n USING (job_id)
        WHERE resultado IS NOT NULL
        GROUP BY ALL ORDER BY execucoes DESC""")

    def execucoes_fora_do_padrao(self):
        return self.sql(self._RUNS_CTE + """
        SELECT job_id, run_id, timestampdiff(SECOND, inicio, fim) AS duracao_s,
               round(timestampdiff(SECOND, inicio, fim)
                     / avg(timestampdiff(SECOND, inicio, fim)) OVER (PARTITION BY job_id), 2) AS vezes_a_media
        FROM runs ORDER BY vezes_a_media DESC LIMIT 10""")


class Lab62Skew(Lab):
    lab_id = "6.2"
    title = "Skew, shuffle e spill"
    domain = 6
    hours = 1.5
    notes = """
Abra o query profile (See performance) das duas versões e compare tempo e linhas por operador.

| Sintoma no Spark UI | Problema | Correção típica |
|---|---|---|
| Duração máxima da task muito acima da mediana | Skew | Salting, AQE skew join, broadcast do lado pequeno |
| Shuffle read/write muito grande | Shuffle excessivo | Filtrar e projetar antes, broadcast join, menos groupBy encadeados |
| Spill (memory) e spill (disk) maiores que zero | Memória insuficiente por partição | Mais partições de shuffle, mais memória no executor |
"""

    def steps(self):
        return [self.agregacao_ingenua, self.agregacao_com_salting]

    def dados_com_skew(self, linhas: int = 5_000_000):
        """90% das linhas caem na chave 1."""
        return self.spark.range(linhas).withColumn(
            "chave", F.when(F.rand() < 0.9, F.lit(1)).otherwise((F.rand() * 1000).cast("int")))

    def agregacao_ingenua(self) -> int:
        return len(self.dados_com_skew().groupBy("chave").count().collect())

    def agregacao_com_salting(self, buckets: int = 16) -> int:
        return len(OrderProcessor.salted_count(self.dados_com_skew(), "chave", buckets).collect())


class Lab63LiquidClustering(Lab):
    lab_id = "6.3"
    title = "Liquid Clustering e predictive optimization"
    domain = 6
    hours = 1.0
    notes = ("Liquid Clustering substitui particionamento e Z-order e não combina com eles. "
             "CLUSTER BY AUTO só em tabelas gerenciadas do UC e depende de predictive optimization, "
             "que roda sozinha OPTIMIZE, VACUUM, ANALYZE e escolhe as chaves.")

    def steps(self):
        return [self.criar_com_cluster_by, self.optimize, self.clustering_columns,
                self.trocar_chaves, self.cluster_by_auto, self.historico]

    @property
    def tabela(self) -> str:
        return self.t("orders_lc")

    def criar_com_cluster_by(self):
        return self.sql(f"CREATE OR REPLACE TABLE {self.tabela} CLUSTER BY (o_custkey, o_orderdate) "
                        f"AS SELECT * FROM {self.t('orders_silver')}")

    def optimize(self):
        return self.sql(f"OPTIMIZE {self.tabela}")

    def clustering_columns(self):
        return self.sql(f"DESCRIBE DETAIL {self.tabela}").select("clusteringColumns", "numFiles")

    def trocar_chaves(self):
        """Troca as chaves sem reescrever os dados."""
        return self.sql(f"ALTER TABLE {self.tabela} CLUSTER BY (o_orderdate)")

    def cluster_by_auto(self):
        return self.sql(f"ALTER TABLE {self.tabela} CLUSTER BY AUTO")

    def historico(self):
        return self.sql(f"DESCRIBE HISTORY {self.tabela}").select("version", "operation", "operationParameters")


class Lab64DiagnosticarFalhas(ConceptualLab):
    lab_id = "6.4"
    title = "Diagnosticar falhas"
    domain = 6
    hours = 0.5
    notes = """
| Erro | Causa provável | O que fazer |
|---|---|---|
| Cluster não sobe | Cota ou falta de capacidade na nuvem, tipo de instância inválido, init script falhando | Ver o event log do cluster, trocar instância, corrigir o init script |
| Conflito de biblioteca | Duas versões do mesmo pacote, biblioteca de cluster contra a do notebook | Fixar versões, biblioteca no escopo do notebook, reiniciar o Python |
| OOM no driver | collect(), toPandas() ou broadcast grande demais | Evitar trazer dados para o driver, aumentar a memória do driver |
| OOM no executor | Skew ou partições grandes demais | Salting, mais partições, mais memória no executor |

No serverless, os dois primeiros casos praticamente não existem; a prova pergunta mesmo assim.
"""
