import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring, to_date


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

def etl_pipeline(clientes_path: str, vendas_path: str):
    try:
        vendas_raw_df = spark.read.text(vendas_path)

        vendas_staging_df = vendas_raw_df.select(
                    substring(col("value"), 1, 5).cast("int").alias("venda_id"),
                    substring(col("value"), 6, 5).cast("int").alias("cliente_id"),
                    substring(col("value"), 11, 5).cast("int").alias("produto_id"),
                    
                    (substring(col("value"), 16, 8) /100)
                    .cast("decimal(8,2)")
                    .alias("valor"),
                    
                    to_date(substring(col("value"), 24, 8)
                        .cast("string"),"yyyyMMdd")
                        .alias("data_venda"))
        
        vendas_staging_df.show()

    except Exception as e:
        return "Error in ETL pipeline: {e}"
    
    return vendas_staging_df



if __name__ == "__main__":
    clientes =  "src/raw/clientes.csv"
    vendas =  "src/raw/vendas.txt"

    etl_pipeline(clientes, vendas)