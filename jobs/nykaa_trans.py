from pyspark.sql.functions import col, expr
import utils as utils

spark = utils.get_spark("TRANSFORM_NYKAA")
raw_nykaa_df = utils.readFromMySQL(spark, "raw_nykaa")

clean_nykaa_df_stg_1 = (
    raw_nykaa_df.select("date","SKU Code","Total Qty","MRP")
    .withColumnRenamed("SKU Code","product_identifier")
    .withColumnRenamed("Total Qty","qty_sold")
    .withColumnRenamed("MRP","mrp"))

clean_nykaa_df_final = (
    clean_nykaa_df_stg_1
    .withColumnRenamed("mrp","amount")
    .select("date","product_identifier","qty_sold","amount")
)

nykaa_final_df = (
 clean_nykaa_df_final
 .groupBy(col("date"),col("product_identifier"))
 .agg(expr("sum(qty_sold) as total_units"),expr("sum(amount) as total_revenue"),expr("'Nykaa' as data_source"))
 )

utils.writeToMySQL(nykaa_final_df, "agg_nykaa")
spark.stop()