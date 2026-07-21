import pyspark.sql.functions as F

def clean_tweet_text(df, text_column="Text"):
    """
    Standardizes tweet text by removing URLs, user mentions, and unwanted punctuation.
    Leaves alphanumeric characters, spaces, and hashtags intact.
    """
    # Convert to lowercase
    df_clean = df.withColumn(text_column, F.lower(F.col(text_column)))
    
    # Remove URLs (http://... or www...)
    df_clean = df_clean.withColumn(
        text_column, 
        F.regexp_replace(F.col(text_column), r"http\S+|www\.\S+", "")
    )
    
    # Remove Twitter @mentions
    df_clean = df_clean.withColumn(
        text_column, 
        F.regexp_replace(F.col(text_column), r"@\w+", "")
    )
    
    # Remove all punctuation EXCEPT alphanumeric characters, spaces, and the # symbol
    df_clean = df_clean.withColumn(
        text_column, 
        F.regexp_replace(F.col(text_column), r"[^a-z0-9\s#]", "")
    )
    
    # Trim excess whitespace
    df_clean = df_clean.withColumn(
        text_column, 
        F.trim(F.regexp_replace(F.col(text_column), r"\s+", " "))
    )
    
    return df_clean

def extract_hashtags_to_array(df, text_column="Text", output_column="hashtags"):
    """
    Parses the cleaned text to extract valid hashtags into a native Spark ArrayType column,
    stripping the '#' symbol so the strings are ready for direct matching.
    """
    # 1. Split text into an array of words
    # 2. Filter the array for elements that start with '#' followed by alphanumeric characters
    df_with_tags = df.withColumn(
        output_column,
        F.expr(f"filter(split({text_column}, ' '), x -> x rlike '^#[a-z0-9]+')")
    )
    
    # Transform the array to remove the leading '#' symbol from each extracted string
    df_final = df_with_tags.withColumn(
        output_column,
        F.expr(f"transform({output_column}, x -> regexp_replace(x, '^#', ''))")
    )
    
    return df_final