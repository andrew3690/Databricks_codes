"""Domínio 7 — Governança e segurança (15%)."""

from __future__ import annotations

from cert_labs.contracts import Lab


class Lab71GerenciadasExternas(Lab):
    lab_id = "7.1"
    title = "Tabelas gerenciadas e externas"
    domain = 7
    hours = 1.0
    conceptual = True
    notes = """
No Free Edition não há external location; o lado externo é só estudo:

    CREATE TABLE t LOCATION 's3://...'   -- exige EXTERNAL LOCATION; no DROP só os metadados somem
    ALTER TABLE t SET MANAGED            -- externa vira gerenciada sem perder o histórico
    ALTER TABLE t UNSET MANAGED          -- desfaz a conversão (em até 14 dias)
"""

    def steps(self):
        return [self.describe_extended, self.criar_copia, self.drop_copia, self.tabelas_dropadas,
                self.undrop_copia]

    @property
    def copia(self) -> str:
        return self.t("orders_silver_copia")

    def describe_extended(self):
        """Confira ``Type: MANAGED`` e a localização."""
        return self.sql(f"DESCRIBE EXTENDED {self.t('orders_silver')}").where(
            "col_name IN ('Type', 'Location', 'Provider', 'Owner')")

    def criar_copia(self):
        return self.sql(f"CREATE OR REPLACE TABLE {self.copia} AS SELECT * FROM {self.t('orders_silver')}")

    def drop_copia(self):
        return self.sql(f"DROP TABLE {self.copia}")

    def tabelas_dropadas(self):
        return self.sql(f"SHOW TABLES DROPPED IN {self.config.namespace}")

    def undrop_copia(self) -> int:
        """Prazo de 7 dias. Com várias dropadas de mesmo nome: ``UNDROP TABLE WITH ID '<id>'``."""
        self.sql(f"UNDROP TABLE {self.copia}")
        return self.spark.table(self.copia).count()


class Lab72Grants(Lab):
    lab_id = "7.2"
    title = "GRANT e REVOKE na hierarquia"
    domain = 7
    hours = 1.5
    notes = """
Crie o grupo ``analistas`` em Settings > Identity and access > Groups; se o Free Edition não
permitir, o lab usa o seu usuário como principal.

* ``SELECT`` sozinho não basta: precisa de ``USE CATALOG`` e ``USE SCHEMA``.
* ``DENY`` clássico só vale no hive_metastore. No UC a negação é política ABAC DENY (Beta), que vence qualquer GRANT.
* ``REVOKE`` só remove o que foi concedido explicitamente.
"""

    GRUPO = "analistas"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._principal: str | None = None

    def steps(self):
        return [self.resolver_principal, self.conceder, self.revogar_tabela,
                self.heranca_pelo_schema, self.limpar_heranca]

    def resolver_principal(self) -> str:
        try:
            self.sql(f"GRANT USE CATALOG ON CATALOG {self.config.catalog} TO `{self.GRUPO}`")
            self._principal = self.GRUPO
        except Exception:  # noqa: BLE001 - grupo pode não existir no Free Edition
            self._principal = self.sql("SELECT current_user() AS u").first()["u"]
        return self._principal

    @property
    def principal(self) -> str:
        return self._principal or self.resolver_principal()

    def conceder(self):
        p, c = self.principal, self.config
        for stmt in (f"GRANT USE CATALOG ON CATALOG {c.catalog} TO `{p}`",
                     f"GRANT USE SCHEMA ON SCHEMA {c.namespace} TO `{p}`",
                     f"GRANT SELECT ON TABLE {self.t('orders_silver')} TO `{p}`"):
            self.sql(stmt)
        return self.sql(f"SHOW GRANTS ON TABLE {self.t('orders_silver')}")

    def revogar_tabela(self):
        self.sql(f"REVOKE SELECT ON TABLE {self.t('orders_silver')} FROM `{self.principal}`")
        return self.sql(f"SHOW GRANTS ON TABLE {self.t('orders_silver')}")

    def heranca_pelo_schema(self):
        """``GRANT SELECT`` no schema vale para tabelas atuais e futuras."""
        self.sql(f"GRANT SELECT ON SCHEMA {self.config.namespace} TO `{self.principal}`")
        self.sql(f"CREATE OR REPLACE TABLE {self.t('tabela_futura')} AS SELECT 1 AS x")
        return self.sql(f"SHOW GRANTS ON TABLE {self.t('tabela_futura')}")

    def limpar_heranca(self):
        self.sql(f"REVOKE SELECT ON SCHEMA {self.config.namespace} FROM `{self.principal}`")
        return self.sql(f"DROP TABLE IF EXISTS {self.t('tabela_futura')}")


class Lab73MascaraFiltro(Lab):
    lab_id = "7.3"
    title = "Máscara de coluna e filtro de linha por grupo"
    domain = 7
    hours = 1.5
    notes = ("Sem grupos, use ``usar_current_user('seu-email')`` antes de consultar para ver o efeito. "
             "Remova a máscara e o filtro antes do Lab 7.4.")

    def __init__(self, *args, grupo_financeiro: str = "financeiro", grupo_gestores: str = "gestores", **kwargs):
        super().__init__(*args, **kwargs)
        self.grupo_financeiro = grupo_financeiro
        self.grupo_gestores = grupo_gestores

    def steps(self):
        return [self.criar_funcao_mascara, self.aplicar_mascara, self.criar_funcao_filtro,
                self.aplicar_filtro, self.consultar, self.remover]

    def criar_funcao_mascara(self, condicao: str | None = None):
        cond = condicao or f"is_account_group_member('{self.grupo_financeiro}')"
        return self.sql(f"""
            CREATE OR REPLACE FUNCTION {self.t('mask_preco')}(p DECIMAL(18,2))
            RETURNS DECIMAL(18,2)
            RETURN CASE WHEN {cond} THEN p ELSE NULL END""")

    def usar_current_user(self, email: str):
        """Alternativa sem grupos: só o e-mail informado vê o preço."""
        return self.criar_funcao_mascara(f"current_user() = '{email}'")

    def aplicar_mascara(self):
        return self.sql(f"ALTER TABLE {self.t('orders_silver')} "
                        f"ALTER COLUMN o_totalprice SET MASK {self.t('mask_preco')}")

    def criar_funcao_filtro(self):
        return self.sql(f"""
            CREATE OR REPLACE FUNCTION {self.t('filtro_urgente')}(prio STRING)
            RETURNS BOOLEAN
            RETURN is_account_group_member('{self.grupo_gestores}') OR prio <> '1-URGENT'""")

    def aplicar_filtro(self):
        return self.sql(f"ALTER TABLE {self.t('orders_silver')} "
                        f"SET ROW FILTER {self.t('filtro_urgente')} ON (o_orderpriority)")

    def consultar(self):
        """Fora dos grupos: preço nulo e pedidos urgentes somem."""
        return self.sql(f"""
            SELECT o_orderpriority, count(*) AS pedidos, count_if(o_totalprice IS NULL) AS precos_mascarados
            FROM {self.t('orders_silver')} GROUP BY ALL ORDER BY o_orderpriority""")

    def remover(self):
        self.sql(f"ALTER TABLE {self.t('orders_silver')} ALTER COLUMN o_totalprice DROP MASK")
        return self.sql(f"ALTER TABLE {self.t('orders_silver')} DROP ROW FILTER")


class Lab74Abac(Lab):
    lab_id = "7.4"
    title = "Políticas ABAC"
    domain = 7
    hours = 1.5
    conceptual = True
    notes = """
Pré-requisitos: máscara do Lab 7.3 removida, tag ``sensivel`` como governed tag e grupo ``financeiro``.

| Recurso | Escopo | Quando usar |
|---|---|---|
| SET MASK e SET ROW FILTER na tabela | Uma tabela | Poucos casos pontuais |
| Política ABAC (CREATE POLICY) | Catálogo, schema ou tabela, por tag | Regra central para tabelas atuais e futuras |
| Política ABAC DENY | Metastore, catálogo ou schema | Bloquear um privilégio acima de qualquer GRANT |
"""
    questions = ("O que acontece com os arquivos no DROP de uma tabela gerenciada e de uma externa?",
                 "Por que a Databricks recomenda ligar a política ABAC no nível mais alto possível?")

    def steps(self):
        return [self.marcar_coluna, self.criar_politica, self.consultar, self.remover_politica,
                self.desmarcar_coluna]

    def marcar_coluna(self):
        return self.sql(f"ALTER TABLE {self.t('orders_silver')} "
                        "ALTER COLUMN o_totalprice SET TAGS ('sensivel' = 'financeiro')")

    def criar_politica(self):
        return self.sql(f"""
            CREATE POLICY mascara_financeiro
            ON SCHEMA {self.config.namespace}
            COLUMN MASK {self.t('mask_preco')}
            TO `account users` EXCEPT `financeiro`
            FOR TABLES
            MATCH COLUMNS has_tag_value('sensivel', 'financeiro') AS col
            ON COLUMN col""")

    def consultar(self):
        return self.sql(f"SELECT count(*) AS pedidos, count_if(o_totalprice IS NULL) AS precos_mascarados "
                        f"FROM {self.t('orders_silver')}")

    def remover_politica(self):
        return self.sql(f"DROP POLICY mascara_financeiro ON SCHEMA {self.config.namespace}")

    def desmarcar_coluna(self):
        return self.sql(f"ALTER TABLE {self.t('orders_silver')} ALTER COLUMN o_totalprice UNSET TAGS ('sensivel')")
