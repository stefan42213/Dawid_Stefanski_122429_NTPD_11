import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import col, to_timestamp, count, sum, window

def main():
    # Zadanie 1: Przygotowanie środowiska
    spark = SparkSession.builder \
        .appName("LAB11_StructuredStreaming") \
        .master("local[*]") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    print(f"Spark version: {spark.version}")

    # Zadanie 2: Strumieniowe wczytywanie danych
    schema = StructType([
        StructField("event_time", StringType()),
        StructField("user_id", StringType()),
        StructField("category", StringType()),
        StructField("amount", DoubleType()),
        StructField("status", StringType()),
    ])

    df = spark.readStream \
        .schema(schema) \
        .option("header", True) \
        .csv("data/input_stream")

    print(f"Is DataFrame streaming? {df.isStreaming}")
    print("Stream schema:")
    df.printSchema()

    df_parsed = df.withColumn("event_time", to_timestamp(col("event_time")))

    # Zadanie 3: Transformacje i agregacje strumieniowe
    summary = df_parsed.filter(col("status") == "paid") \
        .groupBy("category") \
        .agg(
            count("*").alias("events_count"),
            sum("amount").alias("total_amount")
        )

    console_query = summary.writeStream \
        .queryName("console_agg") \
        .format("console") \
        .outputMode("complete") \
        .trigger(processingTime="10 seconds") \
        .start()

    # Zadanie 4: Okna czasowe i watermarking
    window_summary = df_parsed.withWatermark("event_time", "10 minutes") \
        .groupBy(window(col("event_time"), "10 minutes"), col("category")) \
        .agg(count("*").alias("events_count"))

    # Zadanie 5: Zapis wyników i checkpointing
    file_query = window_summary.writeStream \
        .queryName("parquet_agg") \
        .format("parquet") \
        .outputMode("append") \
        .option("path", "data/output_stream") \
        .option("checkpointLocation", "checkpoints/lab11") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("Streaming queries started. Waiting for 60 seconds...")
    # Czekamy na przetworzenie danych generowanych w tle przez generate_data.py
    time.sleep(60)
    
    print("Stopping queries...")
    console_query.stop()
    file_query.stop()
    print("Streaming queries stopped.")

    # Weryfikacja zapisu jako DataFrame batch
    print("\nReading saved Parquet files as Batch DataFrame:")
    try:
        batch_df = spark.read.parquet("data/output_stream")
        batch_df.show(truncate=False)
    except Exception as e:
        print(f"Could not read parquet files (maybe none were generated): {e}")

    spark.stop()

if __name__ == "__main__":
    main()
