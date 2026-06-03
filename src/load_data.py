import psycopg2
from psycopg2 import extras
from util.get_db_connection import get_db_connection
import logging
import os
import csv

def create_data(postgres_conf):
    # Hàm tự động khởi tạo toàn bộ cấu trúc Bảng. Chỉ chạy 1 lần khi khởi động hệ thống.
    logging.info("Đang kiểm tra và khởi tạo Database")

    commands = (
    # Tạo bảng Lookup chứa dữ liệu mã miền và tên quốc gia tương ứng
    f"""
    CREATE TABLE IF NOT EXISTS country_mapping (
        code VARCHAR(10) PRIMARY KEY,
        name VARCHAR(100) NOT NULL
    );
    """,
    # Tạo các bảng Dimension
    f"""
    CREATE TABLE IF NOT EXISTS dim_browser (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255) UNIQUE NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS dim_os (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255) UNIQUE NOT NULL
    );
    """,
    f"""
    CREATE TABLE IF NOT EXISTS dim_country (
        id SERIAL PRIMARY KEY,
        code VARCHAR(10) UNIQUE NOT NULL, 
        name VARCHAR(255) NOT NULL
    );
    """,
    # Tạo bảng Fact
    f"""
    CREATE TABLE IF NOT EXISTS fact_product_views (
        id UUID PRIMARY KEY,
        date DATE,
        hour INT,
        product_id VARCHAR(255),
        store_id VARCHAR(255),
        referrer_url TEXT,
        current_url TEXT,
        browser_id INT REFERENCES dim_browser(id) ON DELETE CASCADE,
        os_id INT REFERENCES dim_os(id) ON DELETE CASCADE,
        country_id INT REFERENCES dim_country(id) ON DELETE CASCADE,
        options JSONB
    );
    """)

    # Mở kết nối trực tiếp xuống Postgres
    conn = get_db_connection(postgres_conf)

    if conn is None:
        return

    try:
        with conn.cursor() as cur:
            for command in commands:
                cur.execute(command)

            conn.commit()
            logging.info("Đã tạo bảng thành công (trong trường hợp bảng chưa tồn tại)")

            # Đọc file CSV và insert dữ liệu mã miền và tên quốc gia tương ứng
            # Xác định đường dẫn tuyệt đối đến file CSV
            current_dir = os.path.dirname(os.path.abspath(__file__))  # Thư mục src/
            project_dir = os.path.dirname(current_dir)  # Thư mục gốc/
            csv_path = os.path.join(project_dir, 'data', 'seeds', 'country_mapping.csv')

            if not os.path.exists(csv_path):
                logging.error(f"Không tìm thấy file Seed Data tại đường dẫn: {csv_path}")
                return

            logging.info(f"Đang đọc từ file: {csv_path}")

            country_records = []
            with open(csv_path, mode='r', encoding='utf-8') as f:
                reader = csv.DictReader(f)  # Đọc dạng dict dựa trên tên cột ở Header
                for row in reader:
                    # Ép về kiểu tuple
                    country_records.append((row['code'].strip(), row['name'].strip()))

            # Upsert dữ liệu vào bảng country_mapping
            if country_records:
                with conn.cursor() as cur:
                    query = f"""
                            INSERT INTO country_mapping (code, name) 
                            VALUES %s 
                            ON CONFLICT (code) DO NOTHING;
                            """
                    extras.execute_values(cur, query, country_records)
                    conn.commit()
                    logging.info(f"[country_mapping] Đã đồng bộ thành công {len(country_records)} bản ghi từ file CSV.")
    except psycopg2.DatabaseError as e:
        logging.error(f"Lỗi PostgreSQL khi tạo bảng: {e}")
        if conn:
            conn.rollback()
    except Exception as e:
        logging.error(f"Lỗi hệ thống khi tạo bảng: {e}")
    finally:
        if conn:
            conn.close()

def upsert_data(df, table_name, columns, check_key, postgres_conf):
    """
        df: DataFrame cần ghi
        table_name: Tên bảng dưới DB
        columns: List các cột cần lấy từ DF để ghi xuống
        check_key: Cột làm khóa chính để báo lỗi trùng lặp
        postgres_conf: thông tin kết nối postgres
    """
    def write_partition(rows):
        # Lấy dữ liệu động dựa trên danh sách 'columns' truyền vào
        # Dùng row[col] để lấy chính xác giá trị của cột đó trong object Row
        values = [tuple(row[col] for col in columns) for row in rows]

        if not values:
            return

        # Mở kết nối trực tiếp xuống Postgres
        conn = get_db_connection(postgres_conf)

        if conn is None:
            return

        try:
            with conn.cursor() as cur:
                cols_str = ", ".join(columns)

                # Trong quá trình upsert, nếu gặp event có trùng id -> không xử lý thêm
                insert_query = f"""
                                    INSERT INTO {table_name} ({cols_str}) 
                                    VALUES %s 
                                    ON CONFLICT ({check_key}) DO NOTHING;
                                """
                extras.execute_values(cur, insert_query, values)
                conn.commit()
                logging.info(f"[{table_name}] Đã xử lý upsert thành công với: {len(values)} bản ghi.")
        except (psycopg2.DatabaseError, Exception) as e:
            logging.error(f"Có lỗi xảy ra, đang Rollback: {e}")
            conn.rollback()
            raise e
        finally:
            conn.close()
            logging.info("Đã đóng kết nối.")

    # Dùng foreachPartition để mỗi worker tự mở connection và insert phần dữ liệu của mình
    df.foreachPartition(write_partition)
