import os
import pyspark.sql.functions as f
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StringType, StructType, StructField, LongType, ArrayType, MapType
from user_agent.user_agent import parse_browser_udf, parse_os_udf, parse_country_udf
import util.config as conf
from src.process_batch_postgres import process_batch_postgres
from src.load_data import create_data
from dotenv import load_dotenv
import logging

# Cấu hình Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Lấy thư mục file hiện tại
current_dir = os.path.dirname(__file__)

# Lấy thư mục gốc của project
project_dir = os.path.abspath(os.path.join(current_dir, ''))

# Lấy thư mục file .env
env_path = os.path.join(project_dir, '.env')

# Load file, nếu không thấy file sẽ báo
if load_dotenv(dotenv_path=env_path):
    logging.info("Đã load thành công cấu hình từ file .env")
else:
    logging.warning("Không tìm thấy file .env, đang sử dụng biến môi trường có sẵn của hệ thống.")

if __name__ == '__main__':
    logging.info(f"project_dir: {project_dir}")

    conf_path_file = project_dir + "/spark.conf"

    conf = conf.Config(conf_path_file)

    spark_conf = conf.spark_conf
    kafka_conf = conf.kafka_conf
    postgres_conf = conf.postgres_conf

    create_data(postgres_conf)

    spark = SparkSession.builder \
        .config(conf=spark_conf) \
        .getOrCreate()

    # Ép Spark chỉ chia 4 partitions khi shuffle
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    # Thêm dòng này để ép Spark CHỈ in ra lỗi nghiêm trọng (ERROR), bỏ qua WARN và INFO
    spark.sparkContext.setLogLevel("ERROR")

    raw_df = spark.readStream \
        .format("kafka") \
        .options(**kafka_conf) \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", 10000) \
        .load()

    # raw_df.printSchema()

    # Biến đổi giá trị value từ binary sang string
    parsed_df = raw_df.withColumn("value",col("value").cast(StringType()))

    json_schema = StructType([
        StructField("id", StringType(), True),
        StructField("api_version", StringType(), True),
        StructField("collection", StringType(), True),
        StructField("current_url", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("email", StringType(), True),
        StructField("ip", StringType(), True),
        StructField("local_time", StringType(), True),
        StructField("option", ArrayType(StringType()), True),
        StructField("product_id", StringType(), True),
        StructField("referrer_url", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("time_stamp", LongType(), True),
        StructField("user_agent", StringType(), True)
    ])

    json_df = parsed_df \
        .withColumn("value_json", f.from_json(col("value"), json_schema)) \
        .selectExpr("value_json.*")

    transformed_df = json_df \
        .withColumn("browser", parse_browser_udf(col("user_agent"))) \
        .withColumn("os", parse_os_udf(col("user_agent"))) \
        .withColumn("country", parse_country_udf(f.coalesce(col("current_url"), col("referrer_url")))) \
        .withColumn("date", f.to_date(col("local_time"))) \
        .withColumn("hour", f.hour(col("local_time")))

    # query = transformed_df \
    #     .writeStream \
    #     .format("console") \
    #     .option("truncate", False) \
    #     .trigger(processingTime="30 seconds") \
    #     .start()

    query = transformed_df \
        .writeStream \
        .foreachBatch(lambda df_batch, batch_id: process_batch_postgres(df_batch, batch_id, postgres_conf)) \
        .outputMode("update") \
        .option("checkpointLocation", "file:///spark/checkpoints/product_views") \
        .trigger(processingTime="30 seconds") \
        .start()
        # For running on local machine
        # .option("checkpointLocation", "./checkpoints/product_views") \

    query.awaitTermination()