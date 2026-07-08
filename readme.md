# 🌤️ Weather Data Pipeline

Pipeline data engineering end-to-end untuk mengumpulkan, memproses, dan menyimpan data cuaca Jakarta secara otomatis setiap hari.

## 🏗️ Arsitektur

```
Open Meteo API → Kafka → PostgreSQL → Spark → MinIO
                                            → PostgreSQL
                         Airflow (scheduler harian)
```

## 🛠️ Tech Stack

| Layer | Teknologi | Fungsi |
|-------|-----------|--------|
| Ingestion | Python, Requests | Ambil data cuaca dari API |
| Streaming | Apache Kafka | Message broker real-time |
| Processing | Apache Spark | Transformasi & enrichment data |
| Storage | PostgreSQL | Database untuk query analisis |
| Data Lake | MinIO (S3-compatible) | Storage file Parquet |
| Orchestration | Apache Airflow | Scheduling pipeline harian |
| Infrastructure | Docker, Docker Compose | Containerization semua service |

## 📁 Struktur Project

```
weather-pipeline/
├── docker-compose.yml          # Orchestrate semua service
├── .env.example                # Template konfigurasi
│
├── ingestion/                  # Layer 1: Ambil data API
│   ├── Dockerfile
│   └── fetch_weather.py        # Producer Kafka
│
├── kafka/                      # Layer 2: Stream processing
│   ├── Dockerfile
│   └── consumer.py             # Consumer Kafka → PostgreSQL
│
├── spark/                      # Layer 3: Transformasi
│   ├── Dockerfile
│   └── transform.py            # Spark job: enrichment data
│
├── airflow/                    # Layer 4: Orchestration
│   ├── Dockerfile
│   └── dags/
│       └── weather_pipeline_dag.py  # DAG harian
│
└── sql/
    └── init.sql                # Inisialisasi tabel PostgreSQL
```

## 🚀 Cara Menjalankan

### Prerequisites
- Docker Desktop
- Git

### 1. Clone repository
```bash
git clone https://github.com/prakosotyt009/weather-pipeline.git
cd weather-pipeline
```

### 2. Setup konfigurasi
```bash
cp .env.example .env
# Edit .env sesuai kebutuhan
```

### 3. Jalankan semua service
```bash
docker compose up -d
```

### 4. Jalankan Spark transformation (pertama kali)
```bash
docker compose run --rm spark
```

### 5. Akses UI Services

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8090 | — |
| MinIO | http://localhost:9001 | minioadmin / minioadmin123 |
| Airflow | http://localhost:8085 | admin / admin123 |

## 📊 Pipeline Flow

### 1. Data Ingestion (Real-time)
- Script Python fetch data cuaca dari **Open Meteo API** setiap 60 detik
- Data dikirim ke **Kafka topic** `weather-raw` sebagai JSON
- Kafka Consumer membaca topic dan menyimpan ke **PostgreSQL** tabel `weather_raw`

### 2. Data Transformation (Harian)
Spark membaca `weather_raw` dan menambah kolom:

| Kolom Baru | Contoh | Keterangan |
|------------|--------|-----------|
| `feels_like_c` | 33.7°C | Suhu terasa berdasarkan kelembaban & angin |
| `heat_index` | Panas | Kategori suhu: Sejuk/Nyaman/Panas/Sangat Panas |
| `wind_category` | Sepoi | Kategori angin: Tenang/Sepoi/Sedang/Kencang |
| `humidity_category` | Sangat Lembab | Kategori kelembaban |
| `fetch_date` | 2026-07-03 | Tanggal fetch |
| `fetch_hour` | 10 | Jam fetch |

### 3. Storage
- **PostgreSQL** `weather_transformed` → siap untuk query & analisis
- **MinIO** `weather-lake/` → backup dalam format Parquet

### 4. Orchestration
Airflow DAG `weather_pipeline` berjalan setiap hari jam 00:00:
```
check_postgres → run_spark_transformation → verify_transformed_data
```

## 🗄️ Schema Database

### Tabel `weather_raw`
```sql
id              SERIAL PRIMARY KEY
city            VARCHAR(100)
latitude        DECIMAL(9,6)
longitude       DECIMAL(9,6)
temperature_c   DECIMAL(5,2)
windspeed_kmh   DECIMAL(6,2)
humidity_pct    DECIMAL(5,2)
weather_code    INTEGER
weather_desc    VARCHAR(100)
fetched_at      TIMESTAMP
```

### Tabel `weather_transformed`
```sql
id                  SERIAL PRIMARY KEY
city                VARCHAR(100)
temperature_c       DECIMAL(5,2)
feels_like_c        DECIMAL(5,2)
heat_index          VARCHAR(50)
windspeed_kmh       DECIMAL(6,2)
wind_category       VARCHAR(50)
humidity_pct        DECIMAL(5,2)
humidity_category   VARCHAR(50)
weather_desc        VARCHAR(100)
fetch_date          DATE
fetch_hour          INTEGER
processed_at        TIMESTAMP
```

## 📸 Screenshots

### Kafka UI — Messages flowing
![Kafka UI](docs/screenshots/Kafka.PNG)

### Airflow — DAG Graph
![Airflow DAG](docs/screenshots/Graph-airflow.PNG)
![Airflow DAG](docs/screenshots/Logs-airflow.PNG)
![Airflow DAG](docs/screenshots/Detail-airflow.png)

### MinIO — Data Lake
![MinIO](docs/screenshots/MinIO.PNG)
![MinIO](docs/screenshots/MinIO-parquet.PNG)

### Spark
![Spark](docs/screenshots/Spark2.PNG)

## 🔧 Konfigurasi

Salin `.env.example` ke `.env` dan sesuaikan:

```env
# PostgreSQL
POSTGRES_USER=dataengineer
POSTGRES_PASSWORD=your_password
POSTGRES_DB=weather_db
POSTGRES_HOST=postgres
POSTGRES_PORT=5432

# Kafka
KAFKA_BROKER=kafka:9092
KAFKA_TOPIC=weather-raw

# MinIO
MINIO_ENDPOINT=minio:9000
MINIO_ACCESS_KEY=your_access_key
MINIO_SECRET_KEY=your_secret_key
MINIO_BUCKET=weather-lake

# Lokasi
LATITUDE=-6.2088
LONGITUDE=106.8456
CITY_NAME=Jakarta
```

## 📚 Pelajaran dari Project Ini

- **Kafka** sebagai message broker untuk decoupling producer & consumer
- **Spark** untuk distributed data processing & transformation
- **MinIO** sebagai S3-compatible data lake lokal
- **Airflow** untuk orchestration & scheduling pipeline
- **Docker Compose** untuk mengelola multi-container application
- **Parquet** format untuk efficient columnar storage

## 👤 Author


- LinkedIn: [https://www.linkedin.com/in/prakoso-triyanto-a16b67146/](https://www.linkedin.com/in/prakoso-triyanto-a16b67146/)
- GitHub: [https://github.com/prakosotyt009](https://github.com/prakosotyt009)