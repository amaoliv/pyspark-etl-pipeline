import pytest
from src import main
from src import buffer
from src.jobs import extract, transform, load


def test_etl_pipeline(monkeypatch, vendas_df, clientes_df):
    monkeypatch.setattr(extract, "read_csv", lambda path: clientes_df)
    monkeypatch.setattr(extract, "read_txt", lambda path: vendas_df)

    monkeypatch.setattr(buffer, "stage_vendas", lambda df: df)
    monkeypatch.setattr(buffer, "stage_clientes", lambda df: df)

    captured_transform_resumo = {}
    captured_transform_balanco = {}

    monkeypatch.setattr(
        transform,
        "generate_resumo_clientes",
        lambda: captured_transform_resumo.setdefault("called", True)
    )

    monkeypatch.setattr(
        transform,
        "generate_balanco_produtos",
        lambda: captured_transform_balanco.setdefault("called", True)
    )

    captured_load = {}
    monkeypatch.setattr(
        load,
        "ingest_curated_data",
        lambda: captured_load.setdefault("called", True)
    )

    monkeypatch.setattr(main.spark, "stop", lambda: None)

    result = main.etl_pipeline("fake_clientes.csv", "fake_vendas.txt")
    assert result is None

    assert captured_transform_resumo.get("called") is True
    assert captured_transform_balanco.get("called") is True
    assert captured_load.get("called") is True
