from pyspark.sql.functions import col
import pyspark.sql.functions as f
from src.load_data import upsert_data
import logging

def read_postgres(spark, table_name, postgres_conf):
    # Hàm read dữ liệu từ postgres
    return spark.read \
        .format("jdbc") \
        .options(**postgres_conf) \
        .option("dbtable", table_name) \
        .load()

def process_batch_postgres(batch_df, batch_id, postgres_conf):
    spark = batch_df.sparkSession

    logging.info(f"--- Đang xử lý batch dữ liệu số: {batch_id} ---")

    # Lưu batch này vào RAM, tránh Spark tính toán lại từ đầu 2 lần.
    batch_df.persist()

    if batch_df.count() == 0:
        batch_df.unpersist()
        return
    # ========================================================
    # ĐỌC VÀ GHI DỮ LIỆU MỚI VÀO TRONG CÁC BẢNG DIMENSION
    # ========================================================

    # Đọc dữ liệu từ bảng Lookup chứa dữ liệu mã miền và tên quốc gia tương ứng
    db_mapping = read_postgres(spark, "country_mapping", postgres_conf) \
                .select(col("code"), col("name"))

    # Lấy thêm cột country_name là tên quốc gia. Nếu chưa tồn tại trong bảng -> gán thêm tiền tố Unknown_
    cleaned_batch_df = batch_df.alias("b") \
                    .join(db_mapping.alias("m"), col("b.country") == col("m.code"), "left") \
                    .selectExpr(
                        "b.*",
                        "COALESCE(m.name, CONCAT('Unknown_', b.country)) AS country_name"
                    )

    cleaned_batch_df.persist()

    # ====== Xử lý các bảng dimension (Browser, OS) ======
    dimensions = [
        {"col_name": "browser", "table": "dim_browser"},
        {"col_name": "os", "table": "dim_os"},
    ]

    for dim in dimensions:
        # Lọc lấy danh sách trình duyệt duy nhất trong batch hiện tại
        unique_df = cleaned_batch_df.select(col(dim["col_name"]).alias("name")).distinct()

        # Chỉ check trùng lặp dựa trên cột 'name'
        upsert_data(unique_df, dim["table"], ["name"], "name", postgres_conf)

        logging.info(f"[{dim['table']}] Đã xử lý upsert thành công cho batch {batch_id}.")

    # ====== Xử lý bảng dimension (dim_country) ======
    unique_country_df = cleaned_batch_df.select(
                            col("country").alias("code"),
                            col("country_name").alias("name")
                        ).distinct()

    # Chỉ check trùng lặp dựa trên cột 'code'
    upsert_data(unique_country_df, "dim_country", ["code", "name"], "code", postgres_conf)

    logging.info(f"[dim_country] Đã xử lý upsert thành công cho batch {batch_id}.")

    # ========================================================
    # ĐỌC NGƯỢC DIMENSION LÊN RAM & JOIN LẤY ID CHO BẢNG FACT
    # ========================================================

    # Kéo các bảng danh mục (đã được cập nhật đầy đủ) từ DB lên RAM
    db_browser = read_postgres(spark, "dim_browser", postgres_conf).select(col("id").alias("b_id"), col("name").alias("b_name"))
    db_os = read_postgres(spark, "dim_os", postgres_conf).select(col("id").alias("o_id"), col("name").alias("o_name"))
    db_country = read_postgres(spark, "dim_country", postgres_conf).select(col("id").alias("c_id"), col("code").alias("c_code"))

    # Thực hiện ép kiểu dữ liệu cho cột option từ Array sang String JSON
    fact_prepared_df = cleaned_batch_df.withColumn("options_json", f.to_json(col("option")))

    # Tiến hành Join liên tiếp để lấy ID tương ứng
    fact_joined_df = fact_prepared_df \
        .join(db_browser, fact_prepared_df.browser == db_browser.b_name, "left") \
        .join(db_os, fact_prepared_df.os == db_os.o_name, "left") \
        .join(db_country, fact_prepared_df.country == db_country.c_code, "left")

    # Lọc lấy đúng các cột theo cấu trúc bảng fact_product_views dưới DB
    fact_final_df = fact_joined_df.select(
        col("id"),
        col("date"),
        col("hour"),
        col("product_id"),
        col("store_id"),
        col("referrer_url"),
        col("current_url"),
        col("b_id").alias("browser_id"),
        col("o_id").alias("os_id"),
        col("c_id").alias("country_id"),
        col("options_json").alias("options")
    )

    # ========================================================
    # GHI DỮ LIỆU VÀO BẢNG FACT BẰNG CƠ CHẾ UPSERT
    # ========================================================
    fact_columns = [
        "id", "date", "hour", "product_id", "store_id",
        "referrer_url", "current_url", "browser_id", "os_id", "country_id", "options"
    ]
    upsert_data(fact_final_df, "fact_product_views", fact_columns, "id", postgres_conf)

    logging.info(f"[fact_product_views] Đã xử lý upsert thành công cho batch {batch_id}.")

    # Dọn dẹp RAM cho batch tiếp theo chạy
    cleaned_batch_df.unpersist()
    batch_df.unpersist()
