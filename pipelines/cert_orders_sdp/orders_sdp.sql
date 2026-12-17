-- Lab 3.5 — gold e qualidade com Spark Declarative Pipelines
-- Arquivo-fonte do pipeline (New > ETL pipeline). Catálogo padrão: workspace | schema padrão: cert

CREATE OR REFRESH STREAMING TABLE orders_bronze_sdp
AS SELECT * FROM STREAM read_files('/Volumes/workspace/cert/landing/orders', format => 'json');

CREATE OR REFRESH STREAMING TABLE orders_silver_sdp (
  CONSTRAINT preco_ok EXPECT (o_totalprice IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT chave_ok EXPECT (o_orderkey IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT data_ok  EXPECT (o_orderdate >= '1990-01-01')
)
AS SELECT o_orderkey, o_custkey, CAST(o_totalprice AS DECIMAL(18,2)) AS o_totalprice,
          CAST(o_orderdate AS DATE) AS o_orderdate, o_orderpriority
FROM STREAM orders_bronze_sdp;

CREATE OR REFRESH MATERIALIZED VIEW receita_mensal
AS SELECT date_trunc('month', o_orderdate) AS mes, SUM(o_totalprice) AS receita
FROM orders_silver_sdp GROUP BY ALL;
