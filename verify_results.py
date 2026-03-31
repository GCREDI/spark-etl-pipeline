"""
Verification script — reads the Parquet output and checks the results.
Run this AFTER the ETL pipeline has been running for at least 2 minutes.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Verify-ETL") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    lake_data = spark.read.parquet("./output/lake/enriched-events/")

    total = lake_data.count()
    print()
    print("=" * 55)
    print("  ETL VERIFICATION REPORT")
    print("=" * 55)
    print(f"  Total events in data lake: {total}")

    if total > 0:
        print("\n  Schema:")
        lake_data.printSchema()

        print("  Device categories:")
        lake_data.groupBy("device_category").count().show()

        print("  Engagement scores:")
        lake_data.groupBy("engagement_score").count().orderBy("engagement_score").show()

        print("  Countries:")
        lake_data.select("country").distinct().show()

        print("  Event dates:")
        lake_data.select("event_date").distinct().show()

        print("  Peak hour breakdown:")
        lake_data.groupBy("is_peak_hour").count().show()
    else:
        print("  No data found yet. Make sure the pipeline has been running for at least 2 minutes.")

    print("=" * 55)

except Exception as e:
    print(f"Error reading data: {e}")
    print("Make sure the ETL pipeline has been running and producing output.")

spark.stop()