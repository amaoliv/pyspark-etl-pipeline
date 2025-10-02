from spark_session import get_spark
import pandas as pd
from pyspark.sql.functions import col

spark = get_spark()

def ingest_curated_data():
    try:
        df = spark.read.parquet("/temp/output/target/resumo_clientes.parquet")
        df2 = spark.read.parquet("/temp/output/target/balanco_produtos.parquet")

        # Export to Excel with separate sheets for each date
        dates_df = df.select("data_venda").distinct().orderBy("data_venda")

        with pd.ExcelWriter("resumo_etl.xlsx") as writer:
            for row in dates_df.toLocalIterator():
                date = row['data_venda']

                sheet = df.filter(col("data_venda") == date).toPandas()
                sheet_name = f"Resumo_Clientes_{date}"
                sheet.to_excel(writer, sheet_name=sheet_name, index=False)

                sheet2 = df2.filter(col("data_venda") == date).toPandas()
                sheet_name2 = f"Balanco_Produtos_{date}"
                sheet2.to_excel(writer, sheet_name=sheet_name2, index=False)

    except Exception as e:
        return f"Error in ingest: {e}"
