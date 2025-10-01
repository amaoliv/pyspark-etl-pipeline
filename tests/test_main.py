import pytest
from src import main

@pytest.fixture
def clientes_path():
    return "src/raw/clientes.csv"

@pytest.fixture
def vendas_path():
    return "src/raw/vendas.txt"


class TestMain:

    def test_etl_pipeline(self, clientes_path, vendas_path):
        result = main.etl_pipeline(clientes_path, vendas_path)

        assert result is not None
        assert result.count() == 2 
        assert "venda_id" in result.columns
        assert "cliente_id" in result.columns
        assert "produto_id" in result.columns
        assert "valor" in result.columns
        assert "data_venda" in result.columns
        
