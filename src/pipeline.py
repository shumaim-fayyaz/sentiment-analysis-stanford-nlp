import os
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from src.config import get_spark_session, RAW_DATA_PATH, DATA_DIR
from src.utils import clean_tweet_text, extract_hashtags_to_array

# Define the explicit schema for Sentiment140 to prevent Spark from inferring it slowly
SCHEMA = StructType([
    StructField("target", IntegerType(), True),
    StructField("id", StringType(), True),
    StructField("date", StringType(), True),
    StructField("flag", StringType(), True),
    StructField("user", StringType(), True),
    StructField("text", StringType(), True)
])

def generate_dev_sample(spark, full_dataset_path, sample_output_path):
    """
    Ingests the full 1.6M dataset and extracts a balanced 10,000-row sample
    to allow smooth development on resource-constrained local machines.
    """
    print("Generating development sample slice from the full dataset...")
    df_full = spark.read.csv(str(full_dataset_path), schema=SCHEMA, header=False)
    
    # Stratify by sentiment target to ensure an even split (0 = Negative, 4 = Positive)
    df_neg = df_full.filter(F.col("target") == 0).limit(5000)
    df_pos = df_full.filter(F.col("target") == 4).limit(5000)
    
    # Combine slices and write to local disk
    df_sample = df_neg.union(df_pos)
    
    # Ensure directories exist
    sample_output_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Coalesce to 1 to write a single manageable CSV file
    df_sample.coalesce(1).write.csv(str(sample_output_path), header=False, mode="overwrite")
    print(f"Sample successfully written to: {sample_output_path}")

def run_analysis(target_hashtag, time_window="1d"):
    """
    Executes the entire distributed analytics pipeline: data loading,
    cleaning, filtering by hashtag, and calculating time-windowed sentiment.
    """
    spark = get_spark_session()
    
    # Safely map shorthand inputs to PySpark-compliant interval strings
    window_mapping = {
        "1d": "1 day",
        "7d": "7 days",
        "1h": "1 hour"
    }
    # Default to '1 day' if an unrecognized format is passed
    spark_window = window_mapping.get(time_window.lower().strip(), "1 day")
    
    # Automated Safeguard: Check if development slice exists
    if not RAW_DATA_PATH.exists():
        full_dataset_path = DATA_DIR / "raw" / "training.1600000.processed.noemoticon.csv"
        if not full_dataset_path.exists():
            raise FileNotFoundError(
                f"Full dataset not found at {full_dataset_path}. Please place it there first."
            )
        generate_dev_sample(spark, full_dataset_path, RAW_DATA_PATH)
    
    # 1. Load the dataset slice
    df = spark.read.csv(str(RAW_DATA_PATH), schema=SCHEMA, header=False)
    
    # 2. Parse out custom Twitter string timestamps into native Spark TimestampType
    # Twitter Format: "Sat May 16 23:58:44 UTC 2009"
    df_timestamped = df.withColumn(
        "timestamp", 
        F.to_timestamp(F.col("date"), "EEE MMM dd HH:mm:ss zzz yyyy")
    )
    
    # 3. Apply the modular cleaning transformations from utils.py
    df_cleaned = clean_tweet_text(df_timestamped, text_column="text")
    df_with_tags = extract_hashtags_to_array(df_cleaned, text_column="text", output_column="hashtags")
    
    # 4. Filter dataset for rows containing the targeted hashtag
    # Lowercase the input search term to maintain case insensitivity
    # 4. Filter dataset for rows containing the targeted search term in the raw text
    search_term = target_hashtag.lower().strip().lstrip("#")
    df_filtered = df_with_tags.filter(F.col("text").contains(search_term))
    
    # 5. Perform distributed time-windowed aggregation
    # Groups by windows (e.g., '1 day', '1 hour') and calculates average sentiment and tweet volumes
    trend_df = df_filtered.groupBy(
        F.window(F.col("timestamp"), spark_window).alias("time_frame")
    ).agg(
        F.round(F.avg("target"), 2).alias("average_sentiment"),
        F.count("id").alias("tweet_volume")
    ).sort("time_frame")
    
    # 6. Format the results for easy JSON consumption by the API layer
    # results = []
    # collected_data = trend_df.collect()
    
    # for row in collected_data:
    #     # Format the window start string safely
    #     start_time = row["time_frame"]["start"].strftime("%Y-%m-%d %H:%M:%S")
    #     results.append({
    #         "time_window": start_time,
    #         "average_sentiment": row["average_sentiment"],
    #         "volume": row["tweet_volume"]
    #     })
        
    # return results
    
    # 6. Format the aggregate results for easy JSON consumption
    results = []
    collected_data = trend_df.collect()
    
    for row in collected_data:
        start_time = row["time_frame"]["start"].strftime("%Y-%m-%d %H:%M:%S")
        results.append({
            "time_window": start_time,
            "average_sentiment": row["average_sentiment"],
            "volume": row["tweet_volume"]
        })
        
    # 7. INTERCEPT RAW DATASTREAM: Extract up to 50 raw tweets
    raw_tweets = []
    collected_tweets = df_filtered.select("timestamp", "user", "text", "target").limit(50).collect()
    
    for t in collected_tweets:
        ts_str = t["timestamp"].strftime("%Y-%m-%d %H:%M:%S") if t["timestamp"] else "Unknown"
        raw_tweets.append({
            "timestamp": ts_str,
            "user": f"@{t['user']}",
            "text": t["text"],
            "score": t["target"]  # 0 is Negative, 4 is Positive
        })
        
    return {
        "trend_data": results,
        "raw_tweets": raw_tweets
    }