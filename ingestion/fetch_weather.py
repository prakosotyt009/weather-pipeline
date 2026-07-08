import os
import time
import json
import requests
from datetime import datetime
from kafka import KafkaProducer

# ── Konfigurasi ──────────────────────────────────────────────────────────────
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC",  "weather-raw")
LATITUDE     = os.getenv("LATITUDE",     "-6.2088")
LONGITUDE    = os.getenv("LONGITUDE",    "106.8456")
CITY_NAME    = os.getenv("CITY_NAME",    "Jakarta")

WEATHER_CODES = {
    0: "Cerah", 1: "Agak berawan", 2: "Berawan sebagian", 3: "Mendung",
    45: "Berkabut", 48: "Kabut beku",
    51: "Gerimis ringan", 53: "Gerimis sedang", 55: "Gerimis lebat",
    61: "Hujan ringan", 63: "Hujan sedang", 65: "Hujan lebat",
    80: "Hujan lokal ringan", 81: "Hujan lokal sedang", 82: "Hujan lokal lebat",
    95: "Badai petir", 96: "Badai + hujan es ringan", 99: "Badai + hujan es lebat",
}

def fetch_weather():
    """Ambil data cuaca dari Open Meteo API."""
    url    = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude":        LATITUDE,
        "longitude":       LONGITUDE,
        "current_weather": "true",
        "hourly":          "relativehumidity_2m",
    }
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    data    = response.json()
    current = data["current_weather"]
    code    = current["weathercode"]

    # Susun jadi dictionary → akan diubah ke JSON saat kirim ke Kafka
    return {
        "city":          CITY_NAME,
        "latitude":      float(LATITUDE),
        "longitude":     float(LONGITUDE),
        "temperature_c": current["temperature"],
        "windspeed_kmh": current["windspeed"],
        "humidity_pct":  data["hourly"]["relativehumidity_2m"][0],
        "weather_code":  code,
        "weather_desc":  WEATHER_CODES.get(code, "Tidak diketahui"),
        "fetched_at":    datetime.utcnow().isoformat(),
    }

def create_producer():
    """Buat Kafka Producer — retry otomatis sampai Kafka siap."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                # Otomatis ubah dict Python → bytes JSON sebelum kirim
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"  ✅ Terhubung ke Kafka: {KAFKA_BROKER}")
            return producer
        except Exception as e:
            print(f"  ⏳ Kafka belum siap, retry 5 detik... ({e})")
            time.sleep(5)

def main():
    print("=" * 55)
    print(f"  Weather PRODUCER dimulai — Kota: {CITY_NAME}")
    print(f"  Mengirim ke topic   : {KAFKA_TOPIC}")
    print("=" * 55)

    producer = create_producer()

    while True:
        try:
            data = fetch_weather()

            # Kirim ke Kafka topic
            producer.send(KAFKA_TOPIC, value=data)
            producer.flush()  # pastikan data benar-benar terkirim

            print(f"[{datetime.now().strftime('%H:%M:%S')}] "
                  f"📤 Terkirim ke Kafka → "
                  f"{data['temperature_c']}°C | "
                  f"{data['weather_desc']} | "
                  f"Kelembaban: {data['humidity_pct']}%")

        except requests.RequestException as e:
            print(f"  ❌ Error API: {e}")
        except Exception as e:
            print(f"  ❌ Error: {e}")

        print(f"  ⏳ Menunggu 60 detik...\n")
        time.sleep(60)

if __name__ == "__main__":
    main()