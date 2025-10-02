from src.jobs import extract

class TestExtract:
    
    def test_read_csv_returns_dataframe(spark, tmp_path):
        path = tmp_path / "clientes.csv"
        with open(path, "w") as f:
            f.write("cliente_id,nome,data_nascimento\n0001,Amanda,2002-01-10\n0002,Mateus,2002-02-02\n")

        data = extract.read_csv(str(path))

        assert data.count() == 2


    def test_read_txt_returns_dataframe(spark, tmp_path):
        path = tmp_path / "vendas.txt"
        with open(path, "w") as f:
            f.write("0000110001000011234527820230401\n0000210002000021208027820230403")

        data = extract.read_txt(str(path))

        assert data.count() == 2
