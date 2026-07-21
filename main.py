import json
from src.pipeline import run_analysis
from src.config import get_spark_session  # Added the missing import

def test_pipeline():
    print("--- Sentiment Trend Analysis: Core Engine Test ---")
    
    # --- TEMPORARY DEBUG CODE (NOW ACTUALLY WORKING) ---
    print("\n--- Checking Sample Data Content ---")
    spark = get_spark_session()
    
    # Read the generated CSV (Spark defaults columns to _c0, _c1, etc. when there is no header)
    df_debug = spark.read.csv("data/raw/sample_dev.csv", header=False)
    
    print("Sample tweet text examples (Column _c5 contains the text):")
    # Show the first 10 rows of the text column to find a valid word to test
    df_debug.select("_c5").show(10, truncate=False)
    # ----------------------------
    
    # Change "google" to ANY common word you see in the printout above (e.g., "work", "day", "sleep")
    test_hashtag = "google" 
    test_window = "1 day"
    
    print(f"\nTarget Search Term: {test_hashtag}")
    print(f"Time Window: {test_window}")
    print("Running analytics pipeline...\n")
    
    try:
        # Execute the pipeline
        results = run_analysis(target_hashtag=test_hashtag, time_window=test_window)
        
        # Print the results
        print("\n--- Analysis Complete ---")
        
        if not results:
            print(f"No tweets found containing '{test_hashtag}' in the sample dataset.")
        else:
            print(json.dumps({
                "status": "success",
                "total_windows_found": len(results),
                "trend_data": results
            }, indent=4))
            
    except Exception as e:
        print(f"\n[ERROR] Pipeline failed: {e}")

if __name__ == "__main__":
    test_pipeline()