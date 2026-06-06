from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, trim, count

spark = SparkSession.builder.appName("HashtagTrends").getOrCreate()

posts_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/posts.csv")

hashtag_counts = (
    posts_df
    .select(explode(split(col("Hashtags"), ",")).alias("hashtag"))
    .select(trim(col("hashtag")).alias("hashtag"))
    .groupBy("hashtag")
    .agg(count("*").alias("frequency"))
    .orderBy(col("frequency").desc())
)

hashtag_counts.coalesce(1).write.mode("overwrite").csv("outputs/hashtag_trends.csv", header=True)

spark.stop()