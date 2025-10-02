from pyspark.sql.functions import col, when
from spark_session import get_spark 

spark = get_spark()

def generate_resumo_clientes():

    try:
        vendas_staging_df = spark.read.parquet("/temp/output/staging/vendas.parquet")
        clientes_staging_df = spark.read.parquet("/temp/output/staging/clientes.parquet")

        # Join vendas and clientes on cliente_id 
        df = vendas_staging_df.join(clientes_staging_df, "cliente_id")
        df.write \
        .mode("overwrite") \
        .parquet("/temp/output/target/vendas_clientes.parquet")
        
        # Aggregate to get total value and total number of sales per client
        df1 = df.groupBy("cliente_id").agg({"valor":"sum"}).withColumnRenamed("sum(valor)", "valor_total")
        df2 = df.groupBy("cliente_id").agg({"venda_id":"count"}).withColumnRenamed("count(venda_id)", "qtd_total_vendas")
        df_join = df1.join(df2, "cliente_id")

        # Calculate average ticket value per client
        df3 = df_join.withColumn("ticket_medio",
        when(
            col("qtd_total_vendas") > 0,
            (col("valor_total") / col("qtd_total_vendas")).cast("decimal(8,2)")
        ).otherwise(0)  )

        # Join with clientes to get client names and select final columns
        df_curated = df3.join(df, "cliente_id").withColumnRenamed("nome_cliente", "nome") \
        .withColumnRenamed("qtd_total_vendas", "quantidade_vendas") \
        .withColumnRenamed("valor_total", "total_vendas").select("cliente_id", "nome", "total_vendas", "quantidade_vendas", "ticket_medio", "data_venda")
    
        df_curated.write \
        .mode("overwrite") \
        .partitionBy("data_venda") \
        .parquet("/temp/output/target/resumo_clientes.parquet")

    except Exception as e:
        return f"Error in generate_resumo_clientes: {e}"
    
def generate_balanco_produtos():
    try:
        df = spark.read.parquet("/temp/output/target/vendas_clientes.parquet")

        # Aggregate to get total sales and number of sales per product
        df2 = df.groupBy("produto_id").agg({"valor":"sum"}).withColumnRenamed("sum(valor)", "total_vendas_produto")
        df3 = df.groupBy("produto_id").agg({"venda_id":"count"}).withColumnRenamed("count(venda_id)", "quantidade_vendas_produto")
        df_join = df2.join(df3, "produto_id")

        # Calculate average ticket value per product
        df3 = df_join.withColumn("ticket_medio_produto",
        when(
            col("quantidade_vendas_produto") > 0,
            (col("total_vendas_produto") / col("quantidade_vendas_produto")).cast("decimal(8,2)")
        ).otherwise(0)  )

        # Join with original df to get sale date and select final columns
        df_curated = df3.join(df, "produto_id").select("produto_id", "total_vendas_produto", "quantidade_vendas_produto", "ticket_medio_produto", "data_venda")

        df_curated.write \
        .mode("overwrite") \
        .partitionBy("data_venda") \
        .parquet("/temp/output/target/balanco_produtos.parquet")

    except Exception as e:
        return f"Error in generate_balanco_produtos: {e}"


   


