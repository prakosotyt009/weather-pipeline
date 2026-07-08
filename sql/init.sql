-- Buat tabel untuk menyimpan data cuaca harian
CREATE TABLE IF NOT EXISTS weather_raw (
    id              SERIAL PRIMARY KEY,
    city            VARCHAR(100)    NOT NULL,
    latitude        DECIMAL(9,6)    NOT NULL,
    longitude       DECIMAL(9,6)    NOT NULL,
    temperature_c   DECIMAL(5,2),           -- suhu dalam Celsius
    windspeed_kmh   DECIMAL(6,2),           -- kecepatan angin
    humidity_pct    DECIMAL(5,2),           -- kelembaban (%)
    weather_code    INTEGER,                -- kode cuaca dari API
    weather_desc    VARCHAR(100),           -- deskripsi cuaca
    fetched_at      TIMESTAMP DEFAULT NOW() -- kapan data diambil
);

-- Buat index agar query berdasarkan kota & waktu lebih cepat
CREATE INDEX IF NOT EXISTS idx_weather_city ON weather_raw(city);
CREATE INDEX IF NOT EXISTS idx_weather_time ON weather_raw(fetched_at);

-- ── TABEL BARU: hasil transformasi Spark ─────────────────────────────────
CREATE TABLE IF NOT EXISTS weather_transformed (
    id                  SERIAL PRIMARY KEY,
    city                VARCHAR(100),
    temperature_c       DECIMAL(5,2),
    feels_like_c        DECIMAL(5,2),       -- suhu terasa
    heat_index          VARCHAR(50),        -- kategori: Sejuk/Nyaman/Panas/Sangat Panas
    windspeed_kmh       DECIMAL(6,2),
    wind_category       VARCHAR(50),        -- kategori: Tenang/Sepoi/Sedang/Kencang
    humidity_pct        DECIMAL(5,2),
    humidity_category   VARCHAR(50),        -- kategori: Kering/Normal/Lembab/Sangat Lembab
    weather_desc        VARCHAR(100),
    fetch_date          DATE,               -- tanggal saja: 2026-06-30
    fetch_hour          INTEGER,            -- jam saja: 9
    processed_at        TIMESTAMP DEFAULT NOW()  -- kapan Spark proses
);

CREATE INDEX IF NOT EXISTS idx_transformed_city ON weather_transformed(city);
CREATE INDEX IF NOT EXISTS idx_transformed_date ON weather_transformed(fetch_date);