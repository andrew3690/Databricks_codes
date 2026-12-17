"""Acesso ao SparkSession e ao dbutils, funcionando no Databricks e em testes locais."""

from __future__ import annotations

from typing import Any


def get_spark():
    """Retorna a sessão ativa (notebook/job) ou cria uma (testes locais)."""
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def get_dbutils(spark=None) -> Any | None:
    """Retorna o dbutils quando roda no Databricks; ``None`` fora dele."""
    try:
        from pyspark.dbutils import DBUtils  # type: ignore

        return DBUtils(spark or get_spark())
    except Exception:
        pass
    try:
        import IPython  # type: ignore

        return IPython.get_ipython().user_ns["dbutils"]
    except Exception:
        return None


def show(obj: Any) -> Any:
    """Mostra o retorno de um passo: DataFrame via ``display``; o resto impresso."""
    from pyspark.sql import DataFrame

    if isinstance(obj, DataFrame):
        display_df(obj)
    elif obj is not None:
        import pprint

        pprint.pprint(obj, width=110, sort_dicts=False)
    return obj


def display_df(df) -> None:
    """Usa o ``display`` do notebook quando existe; senão ``show``."""
    try:
        import IPython  # type: ignore

        IPython.get_ipython().user_ns["display"](df)
    except Exception:
        df.show(truncate=False)
