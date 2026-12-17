# Lab 3.5 — pipeline `cert_orders_sdp` (Spark Declarative Pipelines)

Código declarativo: o pipeline não usa as classes de `cert_labs` (o runtime de pipeline executa
os arquivos de fonte diretamente). O que se faz fora dele (event log, lote novo, view comum,
comparação dos objetos) está em `Lab35PipelineApoio` / `notebooks/03_transformacao/lab_3_5_...`.

## Criar

1. **New > ETL pipeline**, nome `cert_orders_sdp`, catálogo `workspace`, schema `cert`.
2. *Add existing assets* → esta pasta. Comece só com `orders_sdp.sql`.
3. **Run pipeline**.

## Passos

1. No grafo, `orders_silver_sdp` → aba **Data quality**: os 10 preços nulos de cada lote somem.
2. Rode o passo `novo_lote` do notebook do Lab 3.5 (`drop_batch(4)`) e atualize o pipeline: a
   streaming table processa só o lote novo, a materialized view é recalculada.
3. Adicione `orders_silver_py.py` (`@dp.table`, `@dp.expect_or_drop`). Fica no mesmo pipeline
   porque o Free Edition só deixa um pipeline ativo.
4. Volte ao notebook do Lab 3.5 para a view comum e a comparação dos quatro objetos.
