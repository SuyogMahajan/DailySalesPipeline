from pyspark.sql.functions import col, expr
import utils as utils

spark = utils.get_spark("TRANSFORM_ZEPTO")
raw_zepto_df = utils.readFromMySQL(spark, "raw_zepto")

clean_zepto_df_stg_1 = (
    raw_zepto_df.select("Date","SKU Number","Sales (Qty) - Units","MRP")
    .withColumnRenamed("Date","date")
    .withColumnRenamed("SKU Number","product_identifier")
    .withColumnRenamed("Sales (Qty) - Units","qty_sold")
    .withColumnRenamed("MRP","mrp"))

clean_zepto_df_final = (
    clean_zepto_df_stg_1
    .filter("qty_sold > 0 AND mrp > 0")
    .withColumn("amount", col("qty_sold")*col("mrp"))
    .select("date","product_identifier","qty_sold","amount")
)

zepto_final_df = (clean_zepto_df_final
 .groupBy(col("date"),col("product_identifier"))
 .agg(
     expr("sum(qty_sold) as total_units"),
     expr("sum(amount) as total_revenue"),
     expr("'Zepto' as data_source"))
 )

utils.writeToMySQL(zepto_final_df, "agg_zepto")
spark.stop()
