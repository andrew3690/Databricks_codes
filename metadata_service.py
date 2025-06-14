# metadata_service.py

from pyspark.sql import SparkSession
from datetime import datetime
import json
import uuid # Para gerar IDs únicos para os registros no buffer

class MetadataService:
    # Use seu catálogo e database de governança para o buffer
    # Ex: SeuCatalogo.SeuDatabase.metadata_buffer_queue
    _buffer_table_name = "main.governance_test_db.metadata_buffer_queue"
    _spark = None # Inicializar lazily

    @classmethod
    def _get_spark_session(cls):
        """Inicializa a SparkSession se ainda não estiver inicializada."""
        if cls._spark is None:
            cls._spark = SparkSession.builder.appName("MetadataServiceWriter").getOrCreate()
            # Certifique-se de que o catálogo e o database existem, ou crie-os.
            # Ex: cls._spark.sql("CREATE CATALOG IF NOT EXISTS main")
            # Ex: cls._spark.sql("CREATE SCHEMA IF NOT EXISTS main.governance_test_db")
            # Crie a tabela de buffer se não existir
            cls._spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {cls._buffer_table_name} (
                    record_id STRING,
                    metadata_json STRING,
                    timestamp_submitted TIMESTAMP
                ) USING DELTA
            """)
        return cls._spark

    @classmethod
    def submit_metadata_for_async_write(cls, metadata_record: dict):
        """
        Envia o registro de metadados para a tabela Delta de buffer.
        Este método é chamado pelo processo principal e não deve falhar
        para não interromper o pipeline de dados.
        """
        spark = cls._get_spark_session()
        
        try:
            record_id = str(uuid.uuid4()) # ID único para cada registro de buffer
            timestamp_submitted = datetime.now()
            
            # Converte o dicionário para uma string JSON para armazenar no buffer
            record_json = json.dumps(metadata_record)
            
            # Cria um DataFrame de uma única linha para o registro do buffer
            data = [(record_id, record_json, timestamp_submitted)]
            df_to_write = spark.createDataFrame(data, ["record_id", "metadata_json", "timestamp_submitted"])

            # Escreve no buffer (modo append)
            df_to_write.write \
                       .format("delta") \
                       .mode("append") \
                       .saveAsTable(cls._buffer_table_name)
            
            print(f"Metadado de '{metadata_record.get('type')}' para '{metadata_record.get('table', 'N/A')}' enviado ao buffer com ID: {record_id}")
        except Exception as e:
            # Em caso de falha AQUI (o que é raro se o Delta Lake estiver configurado),
            # registre o erro e talvez use um mecanismo de fallback mais robusto,
            # como escrever em um log de emergência ou em uma fila de mensagens mais simples.
            print(f"ERRO CRÍTICO: Falha ao enviar metadados para o buffer! Detalhes: {e}")
            # Não re-lançar a exceção para não parar o pipeline principal