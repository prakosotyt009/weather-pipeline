import os
import time
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Konfigurasi Database ─────────────────────────────────────────────────────
DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "postgres"),
    "port":     os.getenv("POSTGRES_PORT",     "5432"),
    "dbname":   os.getenv("POSTGRES_DB",       "weather_db"),
    "user":     os.getenv("POSTGRES_USER",     "dataengineer"),
    "password": os.getenv("POSTGRES_PASSWORD", "rahasia123"),
}

JDBC_URL = (f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}"
            f"/{DB_CONFIG['dbname']}")

JDBC_PROPS = {
    "user":     DB_CONFIG["user"],
    "password": DB_CONFIG["password"],
    "driver":   "org.postgresql.Driver",
}

# ── Konfigurasi MinIO ────────────────────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",     "weather-lake")

def create_spark_session():
    """Buat Spark session dengan koneksi ke PostgreSQL dan MinIO."""
    return (SparkSession.builder
            .appName("WeatherTransformation")
            # Tidak perlu config spark.jars atau extraClassPath
            # karena JAR sudah ada di /opt/spark/jars/ (folder default)
            .config("spark.hadoop.fs.s3a.endpoint",
                    f"http://{MINIO_ENDPOINT}")
            .config("spark.hadoop.fs.s3a.access.key",
                    MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key",
                    MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl",
                    "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
            .getOrCreate())

def read_from_postgres(spark):
    """Baca data mentah dari tabel weather_raw."""
    print("  📖 Membaca data dari weather_raw...")
    df = spark.read.jdbc(
        url=JDBC_URL,
        table="weather_raw",
        properties=JDBC_PROPS
    )
    print(f"  ✅ Berhasil baca {df.count()} rows")
    return df

def transform(df):
    """Transformasi data — tambah kolom-kolom baru."""
    print("  ⚙️  Menjalankan transformasi...")

    # 1. Suhu terasa
    df = df.withColumn(
        "feels_like_c",
        F.round(
            F.col("temperature_c")
            + (F.col("humidity_pct") - 60) * 0.1
            - F.col("windspeed_kmh") * 0.05,
            1
        )
    )

    # 2. Kategori suhu
    df = df.withColumn(
        "heat_index",
        F.when(F.col("temperature_c") < 20, "Sejuk")
         .when(F.col("temperature_c") < 27, "Nyaman")
         .when(F.col("temperature_c") < 33, "Panas")
         .otherwise("Sangat Panas")
    )

    # 3. Kategori angin
    df = df.withColumn(
        "wind_category",
        F.when(F.col("windspeed_kmh") < 5,  "Tenang")
         .when(F.col("windspeed_kmh") < 20, "Sepoi")
         .when(F.col("windspeed_kmh") < 40, "Sedang")
         .otherwise("Kencang")
    )

    # 4. Kategori kelembaban
    df = df.withColumn(
        "humidity_category",
        F.when(F.col("humidity_pct") < 40, "Kering")
         .when(F.col("humidity_pct") < 60, "Normal")
         .when(F.col("humidity_pct") < 80, "Lembab")
         .otherwise("Sangat Lembab")
    )

    # 5. Ekstrak tanggal & jam
    df = df.withColumn("fetch_date", F.to_date(F.col("fetched_at")))
    df = df.withColumn("fetch_hour", F.hour(F.col("fetched_at")))

    # 6. Pilih kolom final
    df = df.select(
        "city", "temperature_c", "feels_like_c", "heat_index",
        "windspeed_kmh", "wind_category", "humidity_pct",
        "humidity_category", "weather_desc", "fetch_date", "fetch_hour",
    )

    print(f"  ✅ Transformasi selesai — {df.count()} rows siap disimpan")
    return df

def save_to_minio_raw(spark, df_raw):
    """Simpan data MENTAH ke MinIO sebagai Parquet."""
    print("  ☁️  Menyimpan data mentah ke MinIO...")
    path = f"s3a://{MINIO_BUCKET}/raw/weather_raw"
    df_raw.write.mode("overwrite").parquet(path)
    print(f"  ✅ Data mentah tersimpan → s3a://{MINIO_BUCKET}/raw/weather_raw")

def save_to_minio_transformed(df):
    """Simpan data HASIL TRANSFORMASI ke MinIO sebagai Parquet."""
    print("  ☁️  Menyimpan data transformed ke MinIO...")
    path = f"s3a://{MINIO_BUCKET}/transformed/weather_transformed"
    df.write.mode("overwrite").parquet(path)
    print(f"  ✅ Data transformed tersimpan → s3a://{MINIO_BUCKET}/transformed/")

def write_to_postgres(df):
    """Simpan hasil transformasi ke PostgreSQL."""
    print("  💾 Menyimpan ke weather_transformed (PostgreSQL)...")
    df.write.jdbc(
        url=JDBC_URL,
        table="weather_transformed",
        mode="overwrite",
        properties=JDBC_PROPS
    )
    print("  ✅ Data berhasil disimpan ke PostgreSQL!")

def main():
    print("=" * 55)
    print(f"  Spark Transformation Job dimulai")
    print(f"  Waktu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 55)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Baca data mentah dari PostgreSQL
        df_raw = read_from_postgres(spark)

        # 2. Simpan data MENTAH ke MinIO (backup/archive)
        save_to_minio_raw(spark, df_raw)

        # 3. Transformasi data
        df_transformed = transform(df_raw)

        # 4. Simpan hasil transformasi ke MinIO
        save_to_minio_transformed(df_transformed)

        # 5. Simpan hasil transformasi ke PostgreSQL
        write_to_postgres(df_transformed)

        print("\n  📊 Sample hasil transformasi:")
        df_transformed.show(5, truncate=False)

    finally:
        spark.stop()
        print("\n  ✅ Spark session selesai")

if __name__ == "__main__":
    main()