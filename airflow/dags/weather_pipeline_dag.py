from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
import psycopg2
import os

# ── Konfigurasi Default DAG ──────────────────────────────────────────────────
default_args = {
    "owner":            "dataengineer",
    "depends_on_past":  False,        # task tidak tergantung run sebelumnya
    "retries":          2,            # kalau gagal, coba lagi 2x
    "retry_delay":      timedelta(minutes=5),  # tunggu 5 menit sebelum retry
    "email_on_failure": False,
}

# ── Definisi DAG ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="weather_pipeline",               # nama unik DAG
    default_args=default_args,
    description="Pipeline cuaca harian: Kafka → Spark → MinIO → PostgreSQL",
    schedule_interval="0 0 * * *",           # cron: jam 00:00 setiap hari
    start_date=datetime(2026, 1, 1),         # mulai dari tanggal ini
    catchup=False,                           # tidak jalankan run yang terlewat
    tags=["weather", "pipeline", "daily"],   # label untuk filter di UI
) as dag:

    # ── Task 1: Cek koneksi PostgreSQL ───────────────────────────────────────
    def check_postgres():
        """Pastikan PostgreSQL bisa diakses dan tabel sudah ada."""
        print("🔍 Mengecek koneksi PostgreSQL...")
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            dbname=os.getenv("POSTGRES_DB", "weather_db"),
            user=os.getenv("POSTGRES_USER", "dataengineer"),
            password=os.getenv("POSTGRES_PASSWORD", "rahasia123"),
        )
        cur = conn.cursor()

        # Cek jumlah data yang sudah masuk hari ini
        cur.execute("""
            SELECT COUNT(*) FROM weather_raw
            WHERE fetched_at >= CURRENT_DATE
        """)
        count = cur.fetchone()[0]
        print(f"✅ PostgreSQL OK — {count} rows masuk hari ini")

        cur.close()
        conn.close()
        return count

    task_check_postgres = PythonOperator(
        task_id="check_postgres",
        python_callable=check_postgres,
    )

    # ── Task 2: Jalankan Spark Transformation ────────────────────────────────
    task_run_spark = DockerOperator(
        task_id="run_spark_transformation",
        # Pakai image Spark yang sudah kita build
        image="weather-pipeline-spark:latest",
        container_name="spark_transform_airflow",
        # Jalankan script transform.py
        command="python3 transform.py",
        # Sambungkan ke Docker network yang sama
        network_mode="weather-pipeline_default",
        # Hapus container setelah selesai
        auto_remove="success",
        # Pass environment variable dari .env
        environment={
            "POSTGRES_HOST":     os.getenv("POSTGRES_HOST",     "postgres"),
            "POSTGRES_PORT":     os.getenv("POSTGRES_PORT",     "5432"),
            "POSTGRES_DB":       os.getenv("POSTGRES_DB",       "weather_db"),
            "POSTGRES_USER":     os.getenv("POSTGRES_USER",     "dataengineer"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "rahasia123"),
            "MINIO_ENDPOINT":    os.getenv("MINIO_ENDPOINT",    "minio:9000"),
            "MINIO_ACCESS_KEY":  os.getenv("MINIO_ACCESS_KEY",  "minioadmin"),
            "MINIO_SECRET_KEY":  os.getenv("MINIO_SECRET_KEY",  "minioadmin123"),
            "MINIO_BUCKET":      os.getenv("MINIO_BUCKET",      "weather-lake"),
        },
        # Mount Docker socket agar Airflow bisa jalankan container
        docker_url="unix://var/run/docker.sock",
    )

    # ── Task 3: Verifikasi Data Hasil Transformasi ───────────────────────────
    def verify_transformed_data():
        """Cek apakah data berhasil masuk ke weather_transformed."""
        print("🔍 Memverifikasi data hasil transformasi...")
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            dbname=os.getenv("POSTGRES_DB", "weather_db"),
            user=os.getenv("POSTGRES_USER", "dataengineer"),
            password=os.getenv("POSTGRES_PASSWORD", "rahasia123"),
        )
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) FROM weather_transformed")
        count = cur.fetchone()[0]

        # Hapus query processed_at — pakai fetch_date saja
        cur.execute("SELECT MAX(fetch_date) FROM weather_transformed")
        last_date = cur.fetchone()[0]

        cur.close()
        conn.close()

        print(f"✅ weather_transformed: {count} rows")
        print(f"✅ Data terakhir tanggal: {last_date}")

        if count == 0:
            raise ValueError("❌ Tidak ada data di weather_transformed!")

        return count

    task_verify = PythonOperator(
        task_id="verify_transformed_data",
        python_callable=verify_transformed_data,
    )

    # ── Urutan Eksekusi Task ─────────────────────────────────────────────────
    # >> artinya "lanjut ke"
    task_check_postgres >> task_run_spark >> task_verify