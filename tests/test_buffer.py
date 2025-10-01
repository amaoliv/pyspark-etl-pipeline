from src import buffer
from pyspark.sql import SparkSession
import pytest

@pytest.fixture
def clientes_path():
    return "src/raw/clientes.csv"

@pytest.fixture
def vendas_path():
    return "src/raw/vendas.txt"

spark = SparkSession.builder \
        .appName("Test") \
        .getOrCreate()

class TestBuffer:

    def test_vendas_buffer(self, vendas_path):
        vendas_raw_df = spark.read.text(vendas_path)
    
        result = buffer.stage_vendas(vendas_raw_df)

        assert result is not None
        assert result.count() == 3
        assert "venda_id" in result.columns
        assert "cliente_id" in result.columns
        assert "produto_id" in result.columns
        assert "valor" in result.columns
        assert "data_venda" in result.columns
        assert result.schema["venda_id"].dataType.simpleString() == "int"
        assert result.schema["cliente_id"].dataType.simpleString() == "int"
        assert result.schema["produto_id"].dataType.simpleString() == "int"
        assert result.schema["valor"].dataType.simpleString() == "decimal(8,2)"
        assert result.schema["data_venda"].dataType.simpleString() == "date"

    def test_clientes_buffer(self, clientes_path):
        clientes_raw_df = spark.read.option("header", True).csv(clientes_path)

        result = buffer.stage_clientes(clientes_raw_df)

        assert result is not None
        assert "cliente_id" in result.columns
        assert "nome_cliente" in result.columns
        assert result.schema["cliente_id"].dataType.simpleString() == "int"
        assert result.schema["nome_cliente"].dataType.simpleString() == "string"
