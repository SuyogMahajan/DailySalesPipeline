from common import raw_files

def get_spark(app_name="SparkJob"):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )

    return spark

def read_data(spark, filename):
    return (
        spark.read.format("csv")
        .option("inferSchema","true")
        .option("header","true")
        .load(raw_files[filename])
    )

def readFromMySQL(spark, table_name):

    df = spark.read \
      .format("jdbc") \
      .option("url", "jdbc:mysql://mysql-db:3306/ecommerce") \
      .option("driver", "com.mysql.cj.jdbc.Driver") \
      .option("dbtable", table_name) \
      .option("user", "root") \
      .option("password", "root") \
      .load()

    return df

def writeToMySQL(df, table_name):

    df.write \
      .format("jdbc") \
      .option("url", "jdbc:mysql://mysql-db:3306/ecommerce") \
      .option("driver", "com.mysql.cj.jdbc.Driver") \
      .option("dbtable", table_name) \
      .option("user", "root") \
      .option("password", "root") \
      .mode("overwrite") \
      .save()


