# Dự án Xử lý Dữ liệu Thời gian thực với Apache Spark, Kafka và PostgreSQL

Dự án Xây dựng hệ thống Data Pipeline thời gian thực (Real-time ETL) nhằm thu thập, xử lý và lưu trữ dữ liệu hành vi người dùng trên website. Hệ thống sử dụng **Apache Kafka** làm message broker, **Apache Spark** để xử lý phân tán trên cụm **Hadoop YARN**, và lưu trữ kết quả phân tích dưới dạng Star Schema trong **PostgreSQL**

---
## 🏗️ Kiến trúc Hệ thống 

### 1. Luồng dữ liệu (Data Flow)
* **Ingestion (Nguồn dữ liệu):** Dữ liệu log hành vi người dùng (JSON) được stream liên tục vào cụm Apache Kafka.
* **Processing (Xử lý dữ liệu):** Apache Spark đóng vai trò là Streaming Engine:
   * **Extract:** Đọc luồng dữ liệu từ Kafka Topic.
   * **Transform:** Parse JSON Schema, làm sạch dữ liệu, dùng UDF (User Defined Functions) để trích xuất thông tin `browser`, `os` từ `user_agent` và map `country` từ URL.
   * **Load:** Ghi dữ liệu theo cơ chế Micro-batch xuống Database.
* **Storage (Lưu trữ):** PostgreSQL lưu trữ dữ liệu theo mô hình Data Warehouse (Fact & Dimension) để tối ưu cho việc truy vấn báo cáo.
* **Environment (Môi trường):** Triển khai toàn bộ cụm Hadoop (Namenode, Datanode, ResourceManager, NodeManager) bằng Docker. Spark Job được submit lên YARN kèm theo môi trường ảo Python (Conda Pack).

### 2. Hạ tầng Điện toán phân tán (Hadoop YARN Cluster)
Hệ thống triển khai cụm Hadoop hoàn chỉnh bằng Docker Compose (`streaming-network`) với custom image `unigap/hadoop:3.3.6` (Build từ base `ubuntu:24.04` + `Java 8`).
* **Storage Layer (HDFS):** 1 `namenode` & 2 `datanodes`.
* **Compute Layer (YARN):** 1 `resourcemanager` & 2 `nodemanagers`. 
* **Networking:** Các NodeManager được cấu hình DNS `host.docker.internal` để có thể kết nối xuyên mạng (cross-network) ra PostgreSQL cài đặt trên máy Host.
---

## 📂 Cấu trúc Thư mục

```text
Project_Spark/
├── data/
│   └── seeds/
│       └── country_mapping.csv       # Dữ liệu tĩnh dùng để mapping thông tin quốc gia
├── hadoop-conf/                      # Cấu hình cụm Hadoop/YARN cho Spark
├── hadoop/                           # Setup cụm Hadoop/YARN
├── report/
│   └── report.sql                    # Các câu lệnh SQL phục vụ báo cáo/Dashboard sau xử lý
├── src/
│   ├── load_data.py                  # Script load dữ liệu vào PostgreSQL
│   └── process_batch_postgres.py     # Xử lý từng Micro-batch từ Kafka và ghi xuống PostgresSQL
├── user_agent/
│   ├── __init__.py
│   └── user_agent.py                 # Tùy chỉnh để phân tích chuỗi User-Agent
├── util/
│   ├── __init__.py
│   ├── config.py                     # Quản lý đọc biến môi trường từ .env và spark.conf
│   └── get_db_connection.py          # Quản lý kết nối JDBC tới PostgreSQL
├── .env                              # File chứa biến môi trường
├── .gitignore                        # Cấu hình loại bỏ file không đưa lên Git
├── environment.yml                   # Khai báo các thư viện Python (Conda) cần thiết
├── main.py                           # Entry-point của Spark Application
├── pyproject.toml / poetry.lock      # File quản lý package local (Poetry)
└── spark.conf                        # Cấu hình tham số Spark & các dịch vụ sử dụng
```

---

## 🌟 Tính năng nổi bật (Key Features)

1. **Xử lý Thời gian thực với Micro-batch (Real-time Streaming):** Đọc luồng log liên tục từ Kafka, chia nhỏ thành các batch xử lý mỗi 30 giây để đảm bảo độ trễ thấp (low-latency).
2. **Cơ chế Ghi chống trùng lặp (Idempotent Upsert):** Sử dụng cơ chế `ON CONFLICT DO NOTHING` của PostgreSQL, đảm bảo dữ liệu chạy lại (retry) khi fail không bao giờ bị ghi đè hay nhân đôi.
3. **Phân tích thuộc tính phức tạp (PySpark UDFs):** Tự động bóc tách chuỗi `User-Agent` rối rắm thành `browser` và `os`, đồng thời trích xuất `country` từ URL thông qua các hàm UDF tùy chỉnh.
4. **Cập nhật Dimension tự động (Dynamic Star Schema):** Trong mỗi batch, Spark tự động dò tìm các Quốc gia, Trình duyệt, Hệ điều hành mới xuất hiện để Insert vào bảng Danh mục trước, sau đó mới Map ID để ghi vào bảng Fact.
5. **Triển khai Động (Dynamic Environment):** Tự động build và đóng gói toàn bộ thư viện Python (Conda Pack) cùng các custom modules (`modules.zip`), sau đó phân phát cho các Worker Nodes trên cụm YARN.

---

## 🗄️Mô hình Dữ liệu (Data Model - Star Schema)

Hệ thống tự động khởi tạo Data Warehouse trên PostgreSQL với cấu trúc Fact - Dimension như sau:

* **Bảng Tra cứu (Lookup):** `country_mapping` (Đồng bộ từ file CSV seed data).
* **Bảng Danh mục (Dimensions):**
  * `dim_browser` (Trình duyệt)
  * `dim_os` (Hệ điều hành)
  * `dim_country` (Quốc gia - Map từ Tên miền URL)
* **Bảng Sự kiện (Fact):** `fact_product_views` 
  * Chứa thông tin chi tiết của mỗi lượt view: `id`, `date`, `hour`, `product_id`, `store_id`, `referrer_url`, `current_url`, `options (JSONB)`.
  * Liên kết với các bảng Dimension qua các khóa ngoại (`browser_id`, `os_id`, `country_id`).

*(**Cơ chế Load DB:** Spark chủ động update các bảng Dimension trước trong mỗi micro-batch (chỉ insert các danh mục mới), sau đó Join ngược lại để lấy ID Surrogate Keys và tiến hành **UPSERT** dữ liệu vào bảng Fact để chống trùng lặp dữ liệu - Idempotent).*

* **[Xem chi tiết data model tại đây](https://dbdiagram.io/d/Project_Spark-6a1711c9b62396d22c83a5b3)**
---

## 🧩 Chi tiết các Logic Xử lý 

Hệ thống được chia module rõ ràng (Modularized) để dễ bảo trì và mở rộng:
* **`main.py` (Entry Point):** Khởi tạo SparkSession. Định nghĩa JSON Schema chặt chẽ. Đọc luồng dữ liệu (ReadStream) từ Kafka. Áp dụng các hàm UDF để biến đổi dữ liệu thô thành các cột có cấu trúc (browser, os, country). Cuối cùng, gọi `foreachBatch` để đẩy dữ liệu sang module xử lý DB.
* **`src/process_batch_postgres.py` (Core ETL Logic):** Nhận DataFrame của từng Micro-batch. Kéo dữ liệu từ các bảng Dimension hiện tại dưới DB lên RAM. Dùng lệnh `left_anti` join để tìm ra các dimension mới tinh chưa từng có trong DB và Insert chúng. Sau khi DB đã đủ danh mục, tiến hành Join ngược để lấy `Surrogate Keys (ID)` tạo thành Fact DataFrame chuẩn.
* **`src/load_data.py` (Database Interactor):** Chứa hàm `create_data()` để tự động tạo bảng (DDL) và nạp dữ liệu Seed (CSV) khi hệ thống khởi động. Chứa hàm `upsert_data()` sử dụng `psycopg2.extras.execute_values` để ghi lô dữ liệu (Batch Insert) siêu tốc độ xuống bảng Fact.
* **`user_agent/user_agent.py` (Custom Transformers):** Chứa các hàm Python thuần sử dụng thư viện `user-agents` và `urllib` để bóc tách text, sau đó được wrap (gói) lại thành `parse_browser_udf`, `parse_os_udf` để Spark có thể gọi phân tán trên nhiều node.
* **`util/config.py` & `util/get_db_connection.py`:** Xử lý việc đọc biến môi trường từ file `.env` và `spark.conf`, ưu tiên lấy biến động từ `.env` để bảo mật. Quản lý việc tạo Connection xuống Postgres.

---

## 📊 Phục vụ Báo cáo (Analytics Queries)

Dữ liệu đầu ra đáp ứng khả năng truy vấn tức thời cho các Dashboard/Báo cáo sau:

1. **Top 10 `product_id` có lượt view cao nhất trong ngày hiện tại.**
2. **Top 10 Quốc gia có lượt view cao nhất trong ngày hiện tại.**
3. **Top 5 `referrer_url` có lượt view cao nhất trong ngày hiện tại.**
4. **Phân tích theo Quốc gia:** Danh sách `store_id` & lượt view tương ứng (sắp xếp giảm dần) của 1 quốc gia bất kỳ.
5. **Phân bổ thời gian (Product):** Dữ liệu view phân bổ theo giờ của một `product_id` bất kỳ.
6. **Phân bổ thời gian (Thiết bị):** Biến động lượt view theo giờ của từng loại `browser` và `os`.

*(Chi tiết các câu lệnh SQL phục vụ báo cáo được lưu trong thư mục `report/report.sql`)*

---

## 💡 Hướng dẫn Triển khai & Chạy dự án (Local)
1. Chuẩn bị Môi trường
* Hệ điều hành: Linux/Ubuntu (hoặc WSL trên Windows).
* Cài đặt sẵn Docker & Docker Compose.
* PostgreSQL chạy Local (Port 5432).

2. Cấu hình Vượt tường lửa Docker (Host Gateway): Mở PostgreSQL cho phép kết nối từ mạng Docker
* Sửa postgresql.conf: listen_addresses = '*'
* Sửa pg_hba.conf: Thêm dòng host all all 0.0.0.0/0 md5
* Thêm extra_hosts: - "host.docker.internal:host-gateway" vào file docker-compose.yml của cụm Hadoop (cho các service resourcemanager & nodemanager).

3. Khởi tạo hạ tầng hadoop
* Xem chi tiết trong file README.md của phần /hadoop

4. Submit Job lên YARN Cluster
* Tại thư mục gốc của project, cấp quyền phân giải thư mục và thực thi lệnh Docker Submit:
```
docker container stop test-spark || true && \
docker container rm test-spark || true && \
docker run --rm -ti --name test-spark \
--network=streaming-network \
--add-host=host.docker.internal:host-gateway \
-v ./:/spark \
-v spark_lib:/home/spark/.ivy2 \
-v spark_data:/data \
-e HADOOP_CONF_DIR=/spark/hadoop-conf/ \
-e PYSPARK_DRIVER_PYTHON='python' \
-e PYSPARK_PYTHON='./environment/bin/python' \
-e KAFKA_BOOTSTRAP_SERVERS="46.202.167.130:9094,46.202.167.130:9194,46.202.167.130:9294" \
-e KAFKA_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required username="kafka" password="UnigapKafka@2024";' \
-e POSTGRES_URL="jdbc:postgresql://host.docker.internal:5432/postgres" \
-e POSTGRES_HOST="host.docker.internal" \
-e POSTGRES_PORT="5432" \
-e POSTGRES_DATABASE="postgres" \
-e POSTGRES_USER="postgres" \
-e POSTGRES_PASSWORD="huypro132" \
unigap/spark:3.5 bash -c " \
(cd /spark && zip -r /tmp/modules.zip src/ util/ user_agent/ data/) && \
conda env create --file /spark/environment.yml && \
source ~/miniconda3/bin/activate && \
conda activate pyspark_conda_env && \
conda pack -f -o pyspark_conda_env.tar.gz && \
spark-submit \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
--conf spark.yarn.dist.archives=pyspark_conda_env.tar.gz#environment \
--py-files /tmp/modules.zip \
--deploy-mode client \
--master yarn \
/spark/main.py"
```

---

## 🚧 Hạn chế hiện tại (Limitations)

Dù hệ thống đã xử lý được luồng dữ liệu realtime ổn định, nhưng với quy mô Lab/Local, vẫn tồn tại một số hạn chế:
1. **Bottleneck tại bước Upsert Dimension:** Việc thực hiện đọc (Read) và ghi (Write) Dimension trực tiếp xuống PostgreSQL trong từng vòng lặp `foreachBatch` có thể gây thắt cổ chai (bottleneck) nếu lưu lượng stream tăng đột biến.
2. **Triển khai Single-node:** Cụm Hadoop YARN và Database đang chạy chung trên kiến trúc máy đơn (Host Machine/Docker Local), chưa thực sự tận dụng được sức mạnh phân tán vật lý của Spark.

---

## 🗺️ Định hướng Cải tiến (Future Roadmap)

Để nâng cấp dự án này đạt chuẩn Production-ready (Sẵn sàng cho môi trường doanh nghiệp), lộ trình tiếp theo bao gồm:
1. **Sử dụng Cache/Redis cho Dimension Lookup:** Thay vì query PostgreSQL liên tục để map ID, có thể load các Dimension lên in-memory database (như Redis) hoặc sử dụng tính năng Broadcast Variables của Spark để tăng tốc độ Join.
2. **Cloud Migration:** Chuyển đổi việc deploy từ Local Docker sang các dịch vụ Managed Services trên Cloud (AWS EMR / Google Dataproc) và sử dụng Cloud Database (Amazon RDS / Cloud SQL).
3. **Monitoring & Alerting:** Tích hợp Prometheus và Grafana để thu thập metrics của Spark Streaming (Input Rate, Processing Time, Batch Duration) và cảnh báo Kafka Lag.