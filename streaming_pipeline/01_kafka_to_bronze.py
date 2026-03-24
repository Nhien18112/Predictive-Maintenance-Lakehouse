from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

# ==========================================
# 1. KHỞI TẠO SPARK SESSION CHO LAKEHOUSE
# ==========================================
print("Đang khởi tạo Apache Spark Session...")
spark = SparkSession.builder \
    .appName("Thesis_IIoT_Kafka_to_Bronze") \
    .config("spark.jars.packages", 
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "io.delta:delta-spark_2.12:3.1.0,"
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

# Giảm bớt log rác của Spark trên Terminal
spark.sparkContext.setLogLevel("WARN")

# ==========================================
# 2. XỬ LÝ LUỒNG 1: MÁY THỦY LỰC (HYDRAULIC)
# ==========================================
print("Đang kết nối luồng cảm biến Thủy Lực (sensor_hydraulic)...")
hydraulic_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka-1:9094,kafka-2:9094,kafka-3:9094") \
    .option("subscribe", "sensor_hydraulic") \
    .option("startingOffsets", "earliest") \
    .load()

# Giữ nguyên chuỗi JSON thô và thêm siêu dữ liệu (Metadata) để audit
hydraulic_bronze = hydraulic_df.selectExpr(
    "CAST(value AS STRING) as raw_payload",
    "timestamp as kafka_timestamp", # Thời gian Kafka nhận được
    "topic",
    "partition",
    "offset"
).withColumn("ingestion_timestamp", current_timestamp()) # Thời gian Spark xử lý ghi xuống hồ

query_hydraulic = hydraulic_bronze.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://bronze/checkpoints/hydraulic") \
    .start("s3a://bronze/hydraulic_raw")


# ==========================================
# 3. XỬ LÝ LUỒNG 2: ĐỘNG CƠ (NASA C-MAPSS)
# ==========================================
print("Đang kết nối luồng suy hao Động cơ (sensor_cmapss)...")
cmapss_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka-1:9094,kafka-2:9094,kafka-3:9094") \
    .option("subscribe", "sensor_cmapss") \
    .option("startingOffsets", "earliest") \
    .load()

cmapss_bronze = cmapss_df.selectExpr(
    "CAST(value AS STRING) as raw_payload",
    "timestamp as kafka_timestamp",
    "topic",
    "partition",
    "offset"
).withColumn("ingestion_timestamp", current_timestamp())

query_cmapss = cmapss_bronze.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://bronze/checkpoints/cmapss") \
    .start("s3a://bronze/cmapss_raw")


# ==========================================
# 4. KÍCH HOẠT DÂY CHUYỀN
# ==========================================
print("=====================================================")
print("DÂY CHUYỀN INGESTION KAFKA -> BRONZE ĐÃ KÍCH HOẠT!")
print("Dữ liệu đang được ghi liên tục xuống MinIO (Delta Lake).")
print("Nhấn Ctrl+C để dừng.")
print("=====================================================")

# Giữ cho job chạy liên tục 2 luồng song song
spark.streams.awaitAnyTermination()