from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StringType, IntegerType
from pyspark.sql.functions import col, from_csv, regexp_replace, trim, when, to_timestamp, concat_ws, lit

# === 1. Tạo SparkSession ===
spark = SparkSession.builder \
    .appName("CreditCardTransactionsStreaming_DEBUG") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# === 2. Schema string ===
schema_string = """
    User string,
    Card string,
    Year int,
    Month int,
    Day int,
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

# === DEBUG 1: Kiểm tra raw data từ Kafka ===
print("=== DEBUG 1: Raw Kafka Data ===")
debug_query1 = df_raw.selectExpr("CAST(value AS STRING) as raw_csv") \
    .writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

# Chờ một chút để xem data
import time
time.sleep(15)
debug_query1.stop()

# === 4. Parse CSV ===
df_parsed = df_raw.selectExpr("CAST(value AS STRING) as csv") \
    .select(from_csv(col("csv"), schema_string, {"delimiter": ","}).alias("data")) \
    .select("data.*")

# === DEBUG 2: Kiểm tra data sau khi parse ===
print("=== DEBUG 2: Parsed Data ===")
debug_query2 = df_parsed.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(15)
debug_query2.stop()

# === 5. Filter với ít điều kiện hơn ===
print("=== DEBUG 3: Testing Different Filters ===")

# Test 1: Không filter gì cả
df_no_filter = df_parsed

debug_query3a = df_no_filter.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(10)
debug_query3a.stop()

# Test 2: Chỉ filter Is_Fraud
df_simple_filter = df_parsed.filter(col("Is_Fraud") == "No")

debug_query3b = df_simple_filter.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(10)
debug_query3b.stop()

# Test 3: Kiểm tra null values
df_null_check = df_parsed.select(
    col("User"),
    col("Amount"),
    col("Year"),
    col("Is_Fraud"),
    col("Errors"),
    when(col("Amount").isNull(), "NULL").otherwise("NOT_NULL").alias("Amount_Status"),
    when(col("Errors").isNull(), "NULL").otherwise("NOT_NULL").alias("Errors_Status")
)

debug_query3c = df_null_check.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(10)
debug_query3c.stop()

# === 6. Simplified processing - BỎ QUA CÁC FILTER PHỨC TẠP ===
print("=== DEBUG 4: Simplified Processing ===")

df_simple = df_parsed.select(
    col("User"),
    col("Card"), 
    col("Year"),
    col("Month"),
    col("Day"),
    col("Amount"),
    col("Merchant_City"),
    col("Is_Fraud")
).filter(col("Is_Fraud") == "No")  # Chỉ filter cái này thôi

# Ghi ra console để test
debug_query4 = df_simple.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

time.sleep(20)  # Chờ lâu hơn để thấy data
debug_query4.stop()

print("=== DEBUG COMPLETED ===")
spark.stop()