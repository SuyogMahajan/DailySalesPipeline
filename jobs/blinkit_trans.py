from pyspark.sql.functions import col, expr
import utils as utils

spark = utils.get_spark("TRANSFORM_BLINKIT")
raw_blink_df = utils.readFromMySQL(spark, "raw_blinkit")

clean_blink_df_stg_1 = (
    raw_blink_df
    .select("date","item_id","qty_sold","mrp")
    .withColumnRenamed("item_id","product_identifier")
    .withColumnRenamed("mrp", "amount"))

clean_blink_df_final = (
    clean_blink_df_stg_1
    .withColumn("product_identifier",col("product_identifier").cast("string"))
    .select("date","product_identifier","qty_sold","amount")
)

blink_final_df = (
    clean_blink_df_final
    .groupBy(col("date"),col("product_identifier"))
    .agg(expr("sum(qty_sold) as total_units"),expr("sum(amount) as total_revenue"),expr("'Blinkit' as data_source"))
 )

utils.writeToMySQL(blink_final_df, "agg_blinkit")
spark.stop()