from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from configs import kafka_config
from datetime import datetime
import os

# Пакет, необхідний для читання Kafka зі Spark
os.environ[
    'PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 pyspark-shell'

# Створення Spark Session з підтримкою structured streaming
spark = SparkSession.builder \
    .appName("IoTStreamingPipeline") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "false") \
    .config("spark.sql.streaming.checkpointLocation", "./checkpoint") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Starting IoT Streaming Pipeline")
print("*" * 30)

# Читання параметрів алертів з CSV файлу
print("Loading alert conditions from CSV...")
alerts_conditions_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("./alerts_conditions.csv") \
    .withColumnRenamed("id", "rule_id")

print("Alert conditions loaded:")
alerts_conditions_df.show()

# Назви топіків
input_topic = 'yosyp555_building_sensors'
output_topic = 'yosyp555_streaming_alerts'

print(f"Input topic: {input_topic}")
print(f"Output topic: {output_topic}")
print("*" * 30)

# Схема для вхідних даних
sensor_schema = StructType([
    StructField("id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True)
])

# Читання потоку з Kafka
raw_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", kafka_config['security_protocol']) \
    .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism']) \
    .option("kafka.sasl.jaas.config",
            f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";') \
    .option("subscribe", input_topic) \
    .option("startingOffsets", "latest") \
    .option("maxOffsetsPerTrigger", "10") \
    .load()

print("Connected to input Kafka stream")

# Парсинг JSON даних
parsed_stream = raw_stream.selectExpr(
    "CAST(key AS STRING) AS key_deserialized",
    "CAST(value AS STRING) AS value_deserialized",
    "*"
).drop('key', 'value') \
.withColumnRenamed("key_deserialized", "key") \
.withColumn("value_json", from_json(col("value_deserialized"), sensor_schema)) \
.select(
    col("key"),
    col("value_json.id").alias("id"),
    col("value_json.timestamp").alias("timestamp"),
    col("value_json.temperature").alias("temperature"),
    col("value_json.humidity").alias("humidity")
)

# Конвертація timestamp та watermark
streaming_data = parsed_stream.withColumn(
    "event_time",
    to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
).withWatermark("event_time", "10 seconds")

print("Data parsing configured")
print("Starting sliding window aggregation...")

# Агрегація з Sliding Window (1 хвилина, 30 секунд sliding)
aggregated_stream = streaming_data \
    .groupBy(
    window(col("event_time"), "1 minute", "30 seconds"),
    col("id")
) \
    .agg(
    avg("temperature").alias("t_avg"),
    avg("humidity").alias("h_avg"),
    count("*").alias("reading_count")
) \
    .select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("id"),
    round(col("t_avg"), 2).alias("t_avg"),
    round(col("h_avg"), 2).alias("h_avg"),
    col("reading_count")
)


# Функція для обробки батчу та запису алертів
def process_and_write_alerts(df, epoch_id):
    print(f"\n--- Batch {epoch_id} ---")
    print(f"Processing time: {datetime.now()}")

    if df.count() > 0:
        print("Aggregated data:")
        df.show(10, False)

        # Cross Join з умовами алертів
        cross_joined = df.crossJoin(alerts_conditions_df)

        # Фільтрація алертів
        alerts_detected = cross_joined.filter(
            (
                    (col("temperature_min") != -999) & (col("t_avg") < col("temperature_min"))
            ) |
            (
                    (col("temperature_max") != -999) & (col("t_avg") > col("temperature_max"))
            ) |
            (
                    (col("humidity_min") != -999) & (col("h_avg") < col("humidity_min"))
            ) |
            (
                    (col("humidity_max") != -999) & (col("h_avg") > col("humidity_max"))
            )
        )

        if alerts_detected.count() > 0:
            print(f"Alerts detected: {alerts_detected.count()}")

            # Підготовка даних для Kafka (як у вашому прикладі)
            kafka_alerts = alerts_detected.select(
                col("id").alias("key"),
                to_json(
                    struct(
                        struct(
                            col("window_start").alias("start"),
                            col("window_end").alias("end")
                        ).alias("window"),
                        col("t_avg"),
                        col("h_avg"),
                        col("code"),
                        col("message"),
                        date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("timestamp")
                    )
                ).alias("value")
            )

            # Запис у Kafka
            kafka_alerts.write \
                .format("kafka") \
                .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
                .option("kafka.security.protocol", kafka_config['security_protocol']) \
                .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism']) \
                .option("kafka.sasl.jaas.config",
                        f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";') \
                .option("topic", output_topic) \
                .save()

            print(f"Written {kafka_alerts.count()} alerts to Kafka")

            # Показуємо деталі алертів
            for alert_row in alerts_detected.collect():
                print(f"Alert - Sensor: {alert_row['id']}")
                print(f"  Temp: {alert_row['t_avg']}°C, Humidity: {alert_row['h_avg']}%")
                print(f"  Code: {alert_row['code']}, Message: {alert_row['message']}")
        else:
            print("No alerts detected")
    else:
        print("No data in this batch")

    print("*" * 50)

# Запуск streaming pipeline
console_query = aggregated_stream.writeStream \
    .outputMode("append") \
    .foreachBatch(process_and_write_alerts) \
    .trigger(processingTime='20 seconds') \
    .start()

print("Monitoring sensors and writing alerts to Kafka...")
print("Press Ctrl+C to stop")

try:
    console_query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping streaming pipeline...")
    console_query.stop()
    spark.stop()
    print("Streaming pipeline stopped")
