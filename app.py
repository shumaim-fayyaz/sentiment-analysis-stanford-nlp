from flask import Flask, render_template, request, jsonify
from src.pipeline import run_analysis
from src.config import get_spark_session

app = Flask(__name__)

# Pre-warm the Spark engine when the server boots
print("Initializing PySpark Engine...")
spark = get_spark_session()
print("PySpark ready.")

@app.route("/")
def index():
    """Serves the main frontend UI."""
    return render_template("index.html")

@app.route("/api/trend", methods=["GET"])
def get_trend():
    """The API endpoint that the UI will call."""
    hashtag = request.args.get("hashtag")
    window = request.args.get("window", "1 day")
    
    if not hashtag:
        return jsonify({"status": "error", "message": "Hashtag is required"}), 400
        
    try:
        # Run the distributed analytics
        analysis_data = run_analysis(target_hashtag=hashtag, time_window=window)
        
        return jsonify({
            "status": "success",
            "search_parameters": {"hashtag": hashtag, "window": window},
            "total_windows_found": len(analysis_data["trend_data"]),
            "trend_data": analysis_data["trend_data"],
            "raw_tweets": analysis_data["raw_tweets"]
        })
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

if __name__ == "__main__":
    # threaded=False is CRITICAL to prevent PySpark from crashing on an 8GB machine
    app.run(host="127.0.0.1", port=5000, debug=True, threaded=False)