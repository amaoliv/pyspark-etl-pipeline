from jobs import extract, transform 
from spark_session import get_spark 
import buffer

spark = get_spark()

def etl_pipeline(clientes_path: str, vendas_path: str):
    try:
      
        # Extract raw data
        clientes_raw_df = extract.read_csv(clientes_path)
        vendas_raw_df = extract.read_txt(vendas_path)

        # Load to staging area, clean and validate data
        buffer.stage_vendas(vendas_raw_df)
        buffer.stage_clientes(clientes_raw_df)

        # Transform 
        transform.generate_resumo_clientes()
        df = spark.read.parquet("/temp/output/target/resumo_clientes.parquet")
        df.show()

        # Load to target area


        #balanco_produtos = transform.generate_balanco_produtos(vendas_staging_df, clientes_staging_df)
        
        spark.stop()
    except Exception as e:
        return "Error in ETL pipeline: {e}"
    
    return []

if __name__ == "__main__":
    clientes =  "src/raw/clientes.csv"
    vendas =  "src/raw/vendas.txt"

    etl_pipeline(clientes, vendas)