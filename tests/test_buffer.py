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
    
        buffer.stage_vendas(vendas_raw_df)

        assert True

    def test_clientes_buffer(self, clientes_path):
        clientes_raw_df = spark.read.option("header", True).csv(clientes_path)

        buffer.stage_clientes(clientes_raw_df)

        assert True
