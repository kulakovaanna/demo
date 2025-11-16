import sys
sys.path.append("/home/a.kylakova/geo-ds-kit")
from datetime import datetime
from pyspark.conf import SparkConf
from pyspark.sql import functions as f
from geodskit.utils.hive import get_last_partition
from geodskit.utils.spark import SparkClient

HOME_WORK_TABLE = "ds_geocursor.home_work"
TRAFFIC_TABLE = "ds_geocursor.user_traffic"


def salt_join(df1, df2, salt_buckets):
    df1_salted = df1.withColumn("salt", f.floor(f.rand() * salt_buckets))
    df2_salted = df2.withColumn(
        "salt", f.explode(f.array([f.lit(i) for i in range(salt_buckets)]))
    )
    
    return df1_salted.join(df2_salted, ["ghash", "salt"], "left").drop("salt")


conf = (
    SparkConf()
    .setAppName("salt-join")
    .set("spark.dynamicAllocation.maxExecutors", "100")
    .set("spark.executor.cores", "5")
    .set("spark.executor.memory", "8g")
)
spark_client = SparkClient.build(conf=conf)
spark = spark_client.spark
spark.sparkContext.setLogLevel("OFF")

today_dt = datetime.today().date().strftime("%Y-%m-%d")
dt_traffic = get_last_partition(TRAFFIC_TABLE, today_dt)
df_traffic = spark.read.table(TRAFFIC_TABLE).filter(f.col("dt") == dt_traffic)

dt_home_work = get_last_partition(
    HOME_WORK_TABLE,
    today_dt,
    condition={"excluded_holidays": "1", "num_months_retro": "6"},
)
df_home_work = (
    spark.read.table(HOME_WORK_TABLE)
    .filter(
        (f.col("dt") == dt_home_work)
        & (f.col("excluded_holidays") == 1)
        & (f.col("num_months_retro") == 6)
    )
)
df_joined = salt_join(df_traffic, df_home_work, 10)
