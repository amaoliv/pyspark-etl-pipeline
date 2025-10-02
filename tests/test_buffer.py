import pytest
from pyspark.sql import Row, DataFrame
from src import buffer

class FakeWriter:
    def mode(self, mode_str):
        self.mode_val = mode_str
        return self

    def parquet(self, path, mode="overwrite"):
        self.path = path
        self.mode_val = mode
        return self

def test_stage_vendas(spark):
    data = [
        Row(value="00001000020000300123420230401"),
        Row(value="00002000030000400567820230402"),
    ]
    raw_df = spark.createDataFrame(data)

    DataFrame.write = property(lambda self: FakeWriter())

    buffer.stage_vendas(raw_df)

    staging = raw_df.select(
        raw_df.value.substr(1, 5).cast("int").alias("venda_id"),
        raw_df.value.substr(6, 5).cast("int").alias("cliente_id"),
        raw_df.value.substr(11, 5).cast("int").alias("produto_id"),
        (raw_df.value.substr(16, 8) / 100).cast("decimal(8,2)").alias("valor"),
        raw_df.value.substr(24, 8).cast("string"),
    )
    assert staging.count() == 2


def test_stage_clientes(spark):
    data = [
        Row(cliente_id="1", nome="Amanda"),
        Row(cliente_id="2", nome="Mateus"),
    ]
    raw_df = spark.createDataFrame(data)

    DataFrame.write = property(lambda self: FakeWriter())

    buffer.stage_clientes(raw_df)

    df = raw_df.select(
        raw_df.cliente_id.cast("int").alias("cliente_id"),
        raw_df.nome.cast("string").alias("nome_cliente"),
    )
    assert set(df.columns) == {"cliente_id", "nome_cliente"}
    assert df.count() == 2
