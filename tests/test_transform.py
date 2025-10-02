import pytest
import src.jobs.transform as transform
from pyspark.sql import DataFrame

called = {}

class FakeWriter:
    def mode(self, mode_str): return self

    def partitionBy(self, *cols): return self

    def parquet(self, path, mode="overwrite"):
        called["path"] = path
        called["mode"] = mode
        return None

def test_generate_resumo_clientes(monkeypatch):
    monkeypatch.setattr(DataFrame, "write", property(lambda self: FakeWriter()))
    transform.generate_resumo_clientes()
    assert called["path"] == "/temp/output/target/resumo_clientes.parquet"
    assert called["mode"] == "overwrite"

def test_generate_balanco_produtos(spark, vendas_df, monkeypatch):
    monkeypatch.setattr(DataFrame, "write", property(lambda self: FakeWriter()))
    transform.generate_balanco_produtos()
    assert called["path"] == "/temp/output/target/balanco_produtos.parquet"
    assert called["mode"] == "overwrite"
