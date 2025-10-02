import os
import sys

from pyspark import Row
from pyspark.sql import SparkSession
import pytest


@pytest.fixture(scope="session")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = SparkSession.builder.appName("pytest-pyspark-local-testing").getOrCreate()
    yield spark
    spark.stop()

@pytest.fixture
def vendas_df(spark):
    data = [
        Row(venda_id=1, cliente_id=1, produto_id=1, valor=100.0, data_venda="2023-04-01"),
        Row(venda_id=2, cliente_id=1, produto_id=2, valor=200.0, data_venda="2023-04-01"),
        Row(venda_id=3, cliente_id=2, produto_id=1, valor=150.0, data_venda="2023-04-02"),
    ]
    return spark.createDataFrame(data)


@pytest.fixture
def clientes_df(spark):
    data = [
        Row(cliente_id=1, nome_cliente="Amanda"),
        Row(cliente_id=2, nome_cliente="Mateus"),
    ]
    return spark.createDataFrame(data)

@pytest.fixture
def captured_excel():
    return {"sheets": {}}




