# As per Task 1 write the python script for task4
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, avg

spark = SparkSession.builder.appName("TopVerifiedUsers").getOrCreate()

posts_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/posts.csv")
users_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/users.csv")

top_verified_users = (
    posts_df
    .join(users_df, on="UserID", how="inner")
    .filter(col("Verified") == True)
    .withColumn("engagement", col("Likes") + col("Retweets"))
    .groupBy("UserID", "Username", "Country", "AgeGroup")
    .agg(
        count("*").alias("post_count"),
        sum("Likes").alias("total_likes"),
        sum("Retweets").alias("total_retweets"),
        sum("engagement").alias("total_engagement"),
        avg("SentimentScore").alias("avg_sentiment")
    )
    .orderBy(col("total_engagement").desc())
    .limit(10)
)

top_verified_users.coalesce(1).write.mode("overwrite").csv("outputs/top_verified_users.csv", header=True)

spark.stop()