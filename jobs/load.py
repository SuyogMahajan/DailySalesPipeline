from pyspark.sql.functions import col, expr, to_date
import utils as utils

spark = utils.get_spark("LOAD")

daily_sales_blinkit_df = utils.readFromMySQL(spark, "agg_blinkit")
daily_sales_zepto_df = utils.readFromMySQL(spark, "agg_zepto")
daily_sales_nykaa_df = utils.readFromMySQL(spark, "agg_nykaa")
daily_sales_myntra_df = utils.readFromMySQL(spark, "agg_myntra")

final_daily_sales_df = (
    daily_sales_blinkit_df
    .unionByName(daily_sales_zepto_df)
    .unionByName(daily_sales_nykaa_df)
    .unionByName(daily_sales_myntra_df)
)

utils.writeToMySQL(final_daily_sales_df, "daily_sales")
spark.stop()

