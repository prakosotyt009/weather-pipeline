# Mulai dari image Python resmi versi 3.11 yang ringan
FROM python:3.11-slim

# Set folder kerja di dalam container
WORKDIR /app

# PYTHONUNBUFFERED=1 → paksa Python print langsung tanpa buffer
ENV PYTHONUNBUFFERED=1

# Install library Python yang dibutuhkan
# requests  → untuk HTTP call ke API
# psycopg2  → untuk koneksi ke PostgreSQL
# kafka-python → untuk koneksi ke Kafka
RUN pip install requests psycopg2-binary kafka-python

# Copy script ke dalam container
COPY fetch_weather.py .


# Jalankan script saat container hidup
CMD ["python", "fetch_weather.py"]