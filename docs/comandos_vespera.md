# Comandos para revisar na véspera

* `COPY INTO ... FORMAT_OPTIONS ('mergeSchema'='true')` e `COPY_OPTIONS ('force'='true')`
* `cloudFiles.format`, `cloudFiles.schemaLocation`, `cloudFiles.schemaEvolutionMode` e `trigger(availableNow=True)`
* `CONSTRAINT ... EXPECT (...) ON VIOLATION DROP ROW | FAIL UPDATE`
* `CREATE OR REFRESH STREAMING TABLE` e `CREATE OR REFRESH MATERIALIZED VIEW`
* `dbutils.jobs.taskValues.set/get` e `{{tasks.<task>.values.<chave>}}`
* `databricks bundle validate | deploy | run | destroy -t <target>` e `BUNDLE_VAR_<nome>`
* `CLUSTER BY (...)`, `CLUSTER BY AUTO` e `OPTIMIZE`
* `SET MANAGED`, `UNSET MANAGED`, `UNDROP TABLE`
* `ALTER COLUMN ... SET MASK`, `SET ROW FILTER ... ON (...)`, `is_account_group_member()`
* `CREATE POLICY ... MATCH COLUMNS has_tag_value(...)`

## As 10 questões de exemplo do guia

| # | Tema | Resposta certa | Lab |
|---|---|---|---|
| 1 | Skew em um `groupBy` | Salting da chave | 6.2 |
| 2 | Delta e Unity Catalog para rollback e governança | Ver o guia | 1.1 |
| 3 | Entrega de logs de auditoria (formato, latência) | Ver o guia | — |
| 4 | Muitos usuários fazendo SQL ad hoc ao mesmo tempo | Serverless SQL warehouse | 1.2 |
| 5 | Deploy modular e versionado de ETL | Bundles no Git com CI/CD | 5.2, 5.3 |
| 6 | Segredo em um deploy de bundle | Variável do bundle definida pelo ambiente | 5.2 |
| 7 | Máscara de coluna por grupo | Função de máscara com `is_account_group_member` | 7.3 |
| 8 | Desfazer conversão para tabela gerenciada | `ALTER TABLE ... UNSET MANAGED` | 7.1 |
| 9 | Task de job dando "Timed Out" | Ajustar o limite de duração da task | 4.2 |
| 10 | Arquivos chegando em horários imprevisíveis | Gatilho de chegada de arquivo | 4.3 |

## Checklist

- [ ] Reler o exam guide até 09/01, duas semanas antes da prova
- [ ] Testar computador, webcam e conexão no Webassessor, se a prova for online
- [ ] Separar um documento com foto e deixar a mesa limpa
- [ ] Revisar a lista de comandos acima na quinta, 21/01
