import os
import json
import time
import psycopg2
from kafka import KafkaConsumer
from datetime import datetime

# ── Konfigurasi ──────────────────────────────────────────────────────────────
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC",  "weather-raw")
DB_CONFIG    = {
    "host":     os.getenv("POSTGRES_HOST",     "postgres"),
    "port":     os.getenv("POSTGRES_PORT",     "5432"),
    "dbname":   os.getenv("POSTGRES_DB",       "weather_db"),
    "user":     os.getenv("POSTGRES_USER",     "dataengineer"),
    "password": os.getenv("POSTGRES_PASSWORD", "rahasia123"),
}

def create_consumer():
    """Buat Kafka Consumer — retry otomatis sampai Kafka siap."""
    while True:
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                # Otomatis ubah bytes JSON → dict Python saat terima pesan
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                # Kalau consumer baru pertama kali, baca dari pesan paling awal
                auto_offset_reset="earliest",
                # Nama group — Kafka pakai ini untuk track posisi baca
                group_id="weather-consumer-group",
            )
            print(f"  ✅ Consumer terhubung ke topic: {KAFKA_TOPIC}")
            return consumer
        except Exception as e:
            print(f"  ⏳ Kafka belum siap, retry 5 detik... ({e})")
            time.sleep(5)

def save_to_postgres(data):
    """Simpan satu record cuaca ke PostgreSQL."""
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()
    cur.execute("""
        INSERT INTO weather_raw
            (city, latitude, longitude, temperature_c,
             windspeed_kmh, humidity_pct, weather_code, weather_desc)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """, (
        data["city"],        data["latitude"],
        data["longitude"],   data["temperature_c"],
        data["windspeed_kmh"], data["humidity_pct"],
        data["weather_code"], data["weather_desc"],
    ))
    conn.commit()
    cur.close()
    conn.close()

def main():
    print("=" * 55)
    print(f"  Weather CONSUMER dimulai")
    print(f"  Mendengarkan topic : {KAFKA_TOPIC}")
    print(f"  Menyimpan ke       : PostgreSQL → weather_raw")
    print("=" * 55)

    consumer = create_consumer()

    # Loop selamanya — setiap pesan baru dari Kafka langsung diproses
    for message in consumer:
        data = message.value  # sudah jadi dict karena value_deserializer
        try:
            save_to_postgres(data)
            print(f"[{datetime.now().strftime('%H:%M:%S')}] "
                  f"📥 Diterima & disimpan → "
                  f"{data['city']} | "
                  f"{data['temperature_c']}°C | "
                  f"{data['weather_desc']}")
        except Exception as e:
            print(f"  ❌ Gagal simpan ke PostgreSQL: {e}")

if __name__ == "__main__":
    main()