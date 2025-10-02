from unittest.mock import patch, MagicMock
import pandas as pd
from src.jobs import load

def test_ingest_curated_data_hacky_fixed():

    with patch("pandas.ExcelWriter") as mock_writer_class:
        mock_writer = mock_writer_class.return_value.__enter__.return_value

        with patch("src.jobs.load.spark") as mock_spark:
            df_mock = MagicMock()
            df2_mock = MagicMock()
            mock_spark.read.parquet.side_effect = [df_mock, df2_mock]

            df_mock.select.return_value.distinct.return_value.orderBy.return_value.toLocalIterator.return_value = [
                {"data_venda": "2025-10-02"}
            ]

            df_fake = MagicMock()
            df_fake.to_excel = MagicMock()
            df_mock.filter.return_value.toPandas.return_value = df_fake

            df2_fake = MagicMock()
            df2_fake.to_excel = MagicMock()
            df2_mock.filter.return_value.toPandas.return_value = df2_fake

            load.ingest_curated_data()

            assert df_fake.to_excel.call_count == 1
            assert df2_fake.to_excel.call_count == 1
            assert df_fake.to_excel.call_args.kwargs['sheet_name'] == "Resumo_Clientes_2025-10-02"
            assert df2_fake.to_excel.call_args.kwargs['sheet_name'] == "Balanco_Produtos_2025-10-02"
