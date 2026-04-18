from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_csv, regexp_replace, when, to_timestamp, concat_ws, lit, coalesce

# === 1. Tạo SparkSession ===
spark = SparkSession.builder \
    .appName("CreditCardTransactionsStreaming") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# === 2. Schema đơn giản - tất cả string trước ===
schema_string = """
    User string,
    Card string,
    Year string,
    Month string,
    Day string,
    Time string,
    Amount string,
    Use_Chip string,
    Merchant_ID string,
    Merchant_City string,
    Merchant_State string,
    Zip string,
    MCC string,
    Errors string,
    Is_Fraud string
"""

# === 3. Đọc từ Kafka ===
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .load()

# === 4. Parse CSV ===
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as csv") \
    .select(from_csv(col("csv"), schema_string, {"delimiter": ","}).alias("data")) \
    .select("data.*")

# === 5. CHỈ filter Is_Fraud - BỎ QUA filter Errors ===
df_filtered = df_parsed.filter(
    (col("Is_Fraud") == "No") & 
    col("User").isNotNull() &
    col("Amount").isNotNull()
)

# === 6. Làm sạch Amount - KHÔNG filter nữa, chỉ coalesce ===
df_clean = df_filtered.withColumn(
    "Amount_Clean",
    when(col("Amount").rlike(r"^\(.*\)$"),
         -regexp_replace(col("Amount"), "[$,()]", "").cast("double"))
    .otherwise(regexp_replace(col("Amount"), "[$,]", "").cast("double"))
)

# Thay vì filter, dùng coalesce để đảm bảo có giá trị
df_clean = df_clean.withColumn(
    "Amount_Clean", 
    coalesce(col("Amount_Clean"), lit(0.0))
)

# === 7. Tạo timestamp - KHÔNG filter nếu fail ===
df_with_ts = df_clean.withColumn(
    "Transaction_TS",
    to_timestamp(concat_ws(" ", 
        concat_ws("/", col("Day"), col("Month"), col("Year")), 
        col("Time")), "d/M/yyyy HH:mm:ss")
)

# Nếu timestamp fail, dùng current_timestamp
from pyspark.sql.functions import current_timestamp
df_with_ts = df_with_ts.withColumn(
    "Transaction_TS",
    coalesce(col("Transaction_TS"), current_timestamp())
)

# === 8. Quy đổi VNĐ ===
df_vnd = df_with_ts.withColumn("Amount_VND", col("Amount_Clean") * 24000)

# === 9. Tạo Merchant_Name ===
df_final = df_vnd.withColumn(
    "Merchant_Name", 
    coalesce(
        concat_ws("_", lit("Store"), col("MCC"), col("Merchant_City")),
        lit("Unknown_Store")
    )
)

# === 10. Select final columns ===
df_output = df_final.select(
    col("User"),
    col("Card"), 
    col("Transaction_TS"),
    col("Merchant_Name"),
    col("Merchant_City"),
    col("Merchant_State"),
    col("Amount_VND"),
    col("Use_Chip"),
    col("MCC")
)

# === 11. Ghi file với debugging ===
try:
    # Thêm debug để count records
    query = df_output.writeStream \
        .outputMode("append") \
        .format("csv") \
        .option("header", "true") \
        .option("path", "hdfs://localhost:9000/transactions/output") \
        .option("checkpointLocation", "hdfs://localhost:9000/transactions/checkpoint") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    print("Streaming started successfully...")
    print("Monitoring for 60 seconds...")
    
    # Monitor progress
    import time
    for i in range(6):  # 60 seconds total
        time.sleep(10)
        progress = query.lastProgress
        if progress:
            print(f"Batch {i+1}: Input rows = {progress.get('inputRowsPerSecond', 0)}, "
                  f"Processed rows = {progress.get('batchId', 0)}")
    
    query.awaitTermination()
    
except Exception as e:
    print(f"Streaming error: {e}")
    if 'query' in locals():
        query.stop()
    spark.stop()

finally:
    if 'spark' in locals():
        spark.stop()