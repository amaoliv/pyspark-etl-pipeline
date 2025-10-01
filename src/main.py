import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, substring

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

spark = SparkSession.builder.getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

def etl_pipeline(clientes_path: str, vendas_path: str):
    try:
        vendas_raw_df = spark.read.text(vendas_path)
  
        vendas_staging_df = vendas_raw_df.select(
                    substring(col("value"), 1, 5).alias("venda_id"),
                    substring(col("value"), 6, 5).alias("cliente_id"),
                    substring(col("value"), 11, 5).alias("produto_id"),
                    substring(col("value"), 16, 8).alias("valor"),
                    substring(col("value"), 24, 8).alias("data_venda"))

        vendas_staging_df.show()
        vendas_staging_df.printSchema()
        

    except Exception as e:
        return "Error in ETL pipeline: {e}"
    
    return vendas_staging_df



if __name__ == "__main__":
    clientes =  "src/raw/clientes.csv"
    vendas =  "src/raw/vendas.txt"

    etl_pipeline(clientes, vendas)