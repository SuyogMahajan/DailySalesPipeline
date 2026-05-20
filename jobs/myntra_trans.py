from pyspark.sql.functions import col, expr, to_date
import utils as utils

spark = utils.get_spark("TRANSFORM_MYNTRA")
raw_myntra_df = utils.readFromMySQL(spark, "raw_myntra")

clean_myntra_df_stg_1 = (
    raw_myntra_df.select("order_created_date","style_id","sales","mrp_revenue")
    .withColumnRenamed("order_created_date","date")
    .withColumnRenamed("style_id","product_identifier")
    .withColumnRenamed("sales","qty_sold")
    .withColumnRenamed( "mrp_revenue","mrp")
    .withColumn("date",to_date(col("date").cast("string"), "yyyyMMdd"))
    .withColumn("product_identifier",col("product_identifier").cast("string")))

clean_myntra_df_final = (
    clean_myntra_df_stg_1
    .withColumnRenamed("mrp","amount")
    .select("date","product_identifier","qty_sold","amount")
)

myntra_final_df = (clean_myntra_df_final
 .groupBy(col("date"),col("product_identifier"))
 .agg(expr("sum(qty_sold) as total_units"),expr("sum(amount) as total_revenue"),expr("'Myntra' as data_source"))
 )


utils.writeToMySQL(myntra_final_df, "agg_myntra")
spark.stop()