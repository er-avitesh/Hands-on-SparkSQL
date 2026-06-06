# As per Task 1 write the python script for task3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg

spark = SparkSession.builder.appName("SentimentEngagement").getOrCreate()

posts_df = spark.read.option("header", True).option("inferSchema", True).csv("/input/posts.csv")

sentiment_engagement = (
    posts_df
    .withColumn(
        "sentiment_label",
        when(col("SentimentScore") > 0.2, "Positive")
        .when(col("SentimentScore") < -0.2, "Negative")
        .otherwise("Neutral")
    )
    .withColumn("engagement", col("Likes") + col("Retweets"))
    .groupBy("sentiment_label")
    .agg(
        count("*").alias("post_count"),
        avg("Likes").alias("avg_likes"),
        avg("Retweets").alias("avg_retweets"),
        avg("engagement").alias("avg_engagement")
    )
    .orderBy(col("avg_engagement").desc())
)

sentiment_engagement.coalesce(1).write.mode("overwrite").csv("outputs/sentiment_engagement.csv", header=True)

spark.stop()