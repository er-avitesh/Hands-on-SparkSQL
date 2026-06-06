from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, avg

spark = SparkSession.builder.appName("EngagementByAge").getOrCreate()

posts_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/posts.csv")
users_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/users.csv")

engagement_by_age = (
    posts_df
    .join(users_df, on="UserID", how="inner")
    .withColumn("engagement", col("Likes") + col("Retweets"))
    .groupBy("AgeGroup")
    .agg(
        sum("Likes").alias("total_likes"),
        sum("Retweets").alias("total_retweets"),
        sum("engagement").alias("total_engagement"),
        avg("engagement").alias("average_engagement")
    )
    .orderBy(col("total_engagement").desc())
)

engagement_by_age.coalesce(1).write.mode("overwrite").csv("outputs/engagement_by_age.csv", header=True)

spark.stop()