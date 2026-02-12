# 📄 TÀI LIỆU KỸ THUẬT — Real Estate Data Pipeline


## Mục lục

1. [Tổng quan dự án](#1-tổng-quan-dự-án)
2. [Cấu trúc thư mục](#2-cấu-trúc-thư-mục)
3. [Database Schema](#3-database-schema)
4. [Luồng xử lý chính](#4-luồng-xử-lý-chính)

---

## 1. Tổng quan dự án

### 1.1 Mục tiêu dự án

Dự án **Real Estate Data Pipeline** là một hệ thống thu thập (crawl), lưu trữ và biến đổi dữ liệu bất động sản từ nhiều nguồn trực tuyến tại Việt Nam. Hệ thống tự động hóa toàn bộ quy trình:

- **Thu thập dữ liệu** (crawling) từ các nền tảng bất động sản: **OneHousing** và **NhaTot (Chợ Tốt)**.
- **Lưu trữ dữ liệu thô** (Bronze layer) dưới dạng JSONL vào hệ thống file phân tán **SeaweedFS**.
- **Biến đổi & làm sạch dữ liệu** (Silver layer) từ JSONL sang **Parquet** với chuẩn hóa schema, loại bỏ trùng lặp, và xử lý giá trị rác.

Dự án áp dụng mô hình **Medallion Architecture** (Bronze → Silver) phổ biến trong Data Engineering.

### 1.2 Tech Stack

| Thành phần | Công nghệ | Phiên bản | Mô tả |
|---|---|---|---|
| **Orchestration** | Apache Airflow | 2.7.1 | Điều phối, lên lịch và giám sát các pipeline |
| **Web Scraping** | Scrapy | 2.11 | Framework crawl dữ liệu từ API các sàn BĐS |
| **Lưu trữ phân tán** | SeaweedFS | 4.12 | Hệ thống file phân tán lưu Bronze & Silver data |
| **Database (Airflow)** | PostgreSQL | 13 | Metadata database cho Airflow |
| **Xử lý dữ liệu** | Pandas, PyArrow | 2.1.4 | Biến đổi, làm sạch và chuyển đổi format dữ liệu |
| **Container** | Docker, Docker Compose | 3.8 (compose) | Đóng gói và triển khai toàn bộ hệ thống |
| **Ngôn ngữ** | Python | 3.x | Ngôn ngữ chính của toàn bộ dự án |

### 1.3 Kiến trúc hệ thống

![Sơ đồ kiến trúc](diagram.png)





---


## 2. Cấu trúc thư mục

```
real_estate_data_pipeline/
│
├── .env                          # File biến môi trường (hiện đang trống)
├── Dockerfile                    # Image Airflow tùy chỉnh 
├── docker-compose.yml            # Cấu hình toàn bộ hệ thống 
│
├── dags/                         # 📌 Airflow DAGs
│   ├── nhatot_dag.py             #   DAG crawl dữ liệu từ NhaTot
│   ├── onehousing_dag.py         #   DAG crawl dữ liệu từ OneHousing
│   └── silver_transform_dag.py   #   DAG chung biến đổi Bronze → Silver
│
├── real_estate/                  
│   ├── scrapy.cfg                #   Cấu hình deploy Scrapy
│   ├── bronze/                   #   Dữ liệu Bronze local (backup/debug)
│   │   └── onehousing/
│   │       └── year=2026/        #     Dữ liệu phân vùng theo ngày
│   └── real_estate/              #   Module Scrapy chính
│       ├── __init__.py
│       ├── items.py              #     Định nghĩa Scrapy Item 
│       ├── middlewares.py        #     Spider & Downloader Middleware
│       ├── pipelines.py          #     Đẩy dữ liệu lên SeaweedFS
│       ├── settings.py           #     Cấu hình Scrapy 
│       └── spiders/              #   Các Spider thu thập dữ liệu
│           ├── __init__.py
│           ├── onehousing.py     #     Spider crawl API OneHousing
│           └── nhatot.py         #     Spider crawl API NhaTot/Chợ Tốt
│
├── scripts/                      # 📌 Scripts xử lý dữ liệu
│   ├── __init__.py
│   ├── schema.py                 #   Cấu hình schema cho từng nguồn
│   ├── transform_silver.py       #   SilverTransformer — logic biến đổi
│ 
│
├── seaweedfs_data/               # 📌 Volume data của SeaweedFS
│   ├── *.dat                     #   Data files
│   ├── *.idx                     #   Index files
│   └── *.vif                     #   Volume info files
│
└── venv/                         # Python virtual environment
```

### Giải thích các thư mục chính

| Thư mục | Mô tả |
|---|---|
| `dags/` | Chứa các Airflow DAG định nghĩa workflow: crawl → trigger transform. Mỗi nguồn dữ liệu có 1 DAG riêng. |
| `real_estate/real_estate/spiders/` | Chứa các Scrapy Spider — mỗi spider tương ứng với 1 nguồn dữ liệu (OneHousing, NhaTot). |
| `real_estate/real_estate/pipelines.py` | Pipeline xử lý item sau khi crawl — phân loại và đẩy lên SeaweedFS theo batch. |
| `scripts/` | Chứa logic biến đổi dữ liệu (Bronze → Silver) và cấu hình schema cho từng nguồn. |
| `seaweedfs_data/` | Thư mục mount volume cho SeaweedFS container — chứa dữ liệu binary thực tế. |

---

## 3. Database Schema


#### OneHousing Project Schema

| Trường | Kiểu dữ liệu | Mô tả |
|---|---|---|
| `id` | string | ID dự án |
| `name` | string | Tên dự án |
| `address` | string | Địa chỉ |
| `min_selling_price` | numeric | Giá bán thấp nhất |
| `max_selling_price` | numeric | Giá bán cao nhất |
| `total_area` | numeric | Tổng diện tích (ha) |
| `total_property` | numeric | Tổng số sản phẩm |
| `construction_start_date_from` | date | Ngày khởi công |
| `handover_date_from` | date | Ngày bàn giao |
| `developer_name` | string | Chủ đầu tư |
| `ward`, `district`, `city`, `province` | string | Thông tin địa lý |
| `albums` | array | Hình ảnh dự án |
| `master_plan` | string | Bản vẽ tổng thể |
| `quality_indexes` | array | Chỉ số tiện ích |

#### OneHousing Property Schema

| Trường | Kiểu dữ liệu | Mô tả |
|---|---|---|
| `id` | string | ID sản phẩm |
| `title` | string | Tiêu đề |
| `price` | numeric | Giá |
| `area` | numeric | Diện tích |
| `bedroom` | numeric | Số phòng ngủ |
| `project_id` | string | ID dự án liên kết |
| `project_name` | string | Tên dự án |

#### NhaTot Project Schema

| Trường | Kiểu dữ liệu | Mô tả |
|---|---|---|
| `id` | numeric | ID nội bộ |
| `project_oid` | string | Object ID dự án |
| `project_name` | string | Tên dự án |
| `type_name` | string | Loại hình (Chung cư, Biệt thự...) |
| `address` | string | Địa chỉ |
| `ward_name`, `area_name`, `region_name` | string | Phường/Quận/Tỉnh |
| `investor_name` | string | Chủ đầu tư |
| `price_lowest_total` / `price_highest_total` | numeric | Khoảng giá tổng |
| `price_lowest_per_m2` / `price_highest_per_m2` | numeric | Khoảng giá/m² |
| `area_total`, `area_construction` | numeric | Diện tích |
| `geo` | string | Tọa độ (format: "lat,long") |
| `created_at` | date | Ngày tạo |

#### NhaTot Property Schema

| Trường | Kiểu dữ liệu | Mô tả |
|---|---|---|
| `ad_id` | numeric | ID tin đăng |
| `project_oid` | string | ID dự án liên kết |
| `subject` | string | Tiêu đề tin |
| `body` | string | Nội dung chi tiết |
| `price` | numeric | Giá |
| `area` | numeric | Diện tích |
| `category_name` | string | Danh mục |
| `latitude`, `longitude` | numeric | Tọa độ |
| `list_time` | date | Thời gian đăng tin |
| `price_million_per_m2` | numeric | Giá triệu/m² |



---

## 4. Luồng xử lý chính

### 4.1 Luồng tổng quan (End-to-End Pipeline)

```
[Hàng ngày @daily]
        │
        ▼
┌───────────────────┐     ┌───────────────────┐
│ nhatot_dag.py     │     │ onehousing_dag.py │
│                   │     │                   │
│ Task 1: Scrapy    │     │ Task 1: Scrapy    │
│ crawl nhatot      │     │ crawl onehousing  │
│        │          │     │        │          │
│        ▼          │     │        ▼          │
│ Task 2: Trigger   │     │ Task 2: Trigger   │
│ Silver DAG        │     │ Silver DAG        │
│ (conf: nhatot)    │     │ (conf: onehousing)│
└───────────────────┘     └───────────────────┘
         │                         │
         └────────┬────────────────┘
                  ▼
       ┌──────────────────────┐
       │ silver_transform_dag │
       │                      │
       │ 1. Đọc conf (source) │
       │ 2. List files Bronze │
       │ 3. Với mỗi file:     │
       │    - Đọc JSONL       │
       │    - Clean/Transform │
       │    - Lưu Parquet     │
       └──────────────────────┘
```

---

> 📝 **Ghi chú cuối:** Tài liệu này sẽ được cập nhật khi có thay đổi lớn trong kiến trúc hoặc khi thêm nguồn dữ liệu mới. Mọi thành viên trong team đều có trách nhiệm cập nhật phần liên quan đến module mình phụ trách.

