import pytest

@pytest.fixture
def clientes_path():
    return "src/raw/clientes.csv"

@pytest.fixture
def vendas_path():
    return "src/raw/vendas.txt"

class TestExtract:
    def test_read_csv(self, clientes_path):
        assert True

    def test_read_txt(self, vendas_path):
        assert True