from common import raw_files
import utils as utils

spark = utils.get_spark("EXTRACT")

for k,v in raw_files.items():

    raw_df = utils.read_data(spark, k)
    utils.writeToMySQL(raw_df, f"raw_{k}")

spark.stop()