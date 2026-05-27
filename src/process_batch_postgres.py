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

def write_postgres(df, table_name, postgres_conf):
    # Hàm write dữ liệu từ postgres
    df.write \
        .format("jdbc") \
        .options(**postgres_conf) \
        .option("dbtable", table_name) \
        .mode("append") \
        .save()

def process_batch_postgres(batch_df, batch_id, postgres_conf):
    if batch_df.count() == 0: return

    spark = batch_df.sparkSession

    logging.info(f"--- Đang xử lý batch dữ liệu số: {batch_id} ---")

    # Lưu batch này vào RAM, tránh Spark tính toán lại từ đầu 2 lần.
    batch_df.persist()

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

        try:
            # Thử chọc xuống Database, dùng hàm đọc kết nối xuống Postgres và bê toàn bộ bảng lên.
            existed_df = read_postgres(spark, dim["table"], postgres_conf)

            # Lấy danh sách ở unique_df (batch hiện tại), dò xem dữ liệu nào đã xuất hiện ở danh sách existed_df (trong database) thì loại bỏ đi.
            new_df = unique_df.join(existed_df, "name", "left_anti")
        except:
            # Trường hợp chưa hề tồn tại bảng dim -> insert toàn bộ
            new_df = unique_df

        new_df.persist()
        new_count = new_df.count()

        # Ghi danh sách dữ liệu thỏa mãn vào database
        if new_count > 0:
            write_postgres(new_df, dim["table"], postgres_conf)
            logging.info(f"[{dim['table']}] Đã insert thành công: {new_count} bản ghi mới.")
        else:
            logging.info(f"[{dim['table']}] Không có bản ghi mới.")

        # Đếm tổng số lượng HIỆN TẠI trong Database (sau khi ghi)
        try:
            total_count = read_postgres(spark, dim["table"], postgres_conf).count()
            logging.info(f"[{dim['table']}] Tổng số trong DB: {total_count} bản ghi.")
        except Exception as e:
            logging.error(f"[{dim['table']}] Lỗi đếm tổng: {e}")

        new_df.unpersist()

    # ====== Xử lý bảng dimension (dim_country) ======
    unique_country_df = cleaned_batch_df.select(
                            col("country").alias("code"),
                            col("country_name").alias("name")
                        ).distinct()

    try:
        existed_country_df = read_postgres(spark, "dim_country", postgres_conf)

        # Chỉ check trùng lặp dựa trên cột 'code'
        new_country_df = unique_country_df.alias("u") \
                        .join(existed_country_df.alias("e"), col("u.code") == col("e.code"), "left_anti") \
                        .select(col("u.code"), col("u.name"))
    except:
        new_country_df = unique_country_df

    new_country_df.persist()

    if new_country_df.count() > 0:
        write_postgres(new_country_df, "dim_country", postgres_conf)
        logging.info(f"[dim_country] Đã insert thành công: {new_country_df.count()} bản ghi mới.")
    else:
        logging.info(f"[dim_country] Không có bản ghi mới.")

    # Đếm tổng số lượng HIỆN TẠI trong Database (sau khi ghi)
    try:
        total_country_count = read_postgres(spark, "dim_country", postgres_conf).count()
        logging.info(f"[dim_country] Tổng số trong DB: {total_country_count} bản ghi.")
    except Exception as e:
        logging.error(f"[dim_country] Lỗi đếm tổng: {e}")

    new_country_df.unpersist()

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
    upsert_data(fact_final_df, postgres_conf)

    # Dọn dẹp RAM cho batch tiếp theo chạy
    cleaned_batch_df.unpersist()
    batch_df.unpersist()
