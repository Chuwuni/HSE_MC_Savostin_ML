-- =============================================================
-- DDL: Схема базы данных для нефтяного аналитического pipeline
-- =============================================================

-- ─────────────────────────────────────────────
-- Задание 1: Аналитика добычи
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS wells (
    well_id     SERIAL PRIMARY KEY,
    name        TEXT NOT NULL,
    field_name  TEXT,
    region      TEXT,
    start_date  DATE,
    operator    TEXT,
    status      TEXT  -- active / suspended / maintenance
);

CREATE TABLE IF NOT EXISTS production (
    prod_id         SERIAL PRIMARY KEY,
    well_id         INT REFERENCES wells(well_id),
    date            DATE NOT NULL,
    oil_ton         NUMERIC(10,2),
    gas_m3          NUMERIC(12,2),
    water_m3        NUMERIC(12,2),
    energy_kwh      NUMERIC(12,2),
    downtime_hours  NUMERIC(5,2),
    temperature     NUMERIC(5,2),
    pressure        NUMERIC(5,2),
    -- служебные поля для incremental загрузки
    created_at      TIMESTAMP DEFAULT NOW(),
    updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_production_date    ON production(date);
CREATE INDEX IF NOT EXISTS idx_production_well    ON production(well_id);
CREATE INDEX IF NOT EXISTS idx_production_updated ON production(updated_at);

-- ─────────────────────────────────────────────
-- Задание 2: Прогноз дебита (ML)
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS well_telemetry (
    record_id       SERIAL PRIMARY KEY,
    well_id         INT REFERENCES wells(well_id),
    timestamp       TIMESTAMP,
    pump_speed_rpm  NUMERIC(8,2),
    pump_current    NUMERIC(8,2),
    pressure_in     NUMERIC(8,2),
    pressure_out    NUMERIC(8,2),
    temperature     NUMERIC(5,2),
    vibration       NUMERIC(5,2),
    oil_flow_rate   NUMERIC(8,2),
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_telemetry_ts   ON well_telemetry(timestamp);
CREATE INDEX IF NOT EXISTS idx_telemetry_well ON well_telemetry(well_id);

CREATE TABLE IF NOT EXISTS well_targets (
    well_id       INT REFERENCES wells(well_id),
    date          DATE,
    daily_oil_ton NUMERIC(10,2),
    PRIMARY KEY (well_id, date)
);

-- ─────────────────────────────────────────────
-- Задание 3: Аномалии и отказ оборудования
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pumps (
    pump_id      SERIAL PRIMARY KEY,
    well_id      INT REFERENCES wells(well_id),
    type         TEXT,
    install_date DATE,
    manufacturer TEXT,
    model        TEXT
);

CREATE TABLE IF NOT EXISTS pump_sensors (
    record_id   SERIAL PRIMARY KEY,
    pump_id     INT REFERENCES pumps(pump_id),
    timestamp   TIMESTAMP,
    temperature NUMERIC(5,2),
    vibration   NUMERIC(5,2),
    current     NUMERIC(8,2),
    rpm         NUMERIC(8,2),
    pressure    NUMERIC(8,2),
    created_at  TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pump_sensors_ts   ON pump_sensors(timestamp);
CREATE INDEX IF NOT EXISTS idx_pump_sensors_pump ON pump_sensors(pump_id);

CREATE TABLE IF NOT EXISTS pump_failures (
    failure_id     SERIAL PRIMARY KEY,
    pump_id        INT REFERENCES pumps(pump_id),
    failure_date   TIMESTAMP,
    failure_type   TEXT,
    downtime_hours NUMERIC(5,2)
);

-- ─────────────────────────────────────────────
-- Задание 4: Логистика и поставки
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS drivers (
    driver_id        SERIAL PRIMARY KEY,
    name             TEXT,
    experience_years INT,
    region           TEXT
);

CREATE TABLE IF NOT EXISTS vehicles (
    vehicle_id    SERIAL PRIMARY KEY,
    plate_number  TEXT,
    capacity_ton  NUMERIC(8,2),
    fuel_type     TEXT
);

CREATE TABLE IF NOT EXISTS deliveries (
    delivery_id        SERIAL PRIMARY KEY,
    date               DATE,
    source             TEXT,
    destination        TEXT,
    product_type       TEXT,
    volume_ton         NUMERIC(10,2),
    cost_usd           NUMERIC(10,2),
    delay_hours        NUMERIC(6,2),
    distance_km        NUMERIC(8,2),
    weather_conditions TEXT,
    driver_id          INT REFERENCES drivers(driver_id),
    vehicle_id         INT REFERENCES vehicles(vehicle_id),
    created_at         TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_deliveries_date   ON deliveries(date);
CREATE INDEX IF NOT EXISTS idx_deliveries_driver ON deliveries(driver_id);

-- ─────────────────────────────────────────────
-- Дополнительно: Oil Stations
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS oil_stations (
    station_id        SERIAL PRIMARY KEY,
    station_name      VARCHAR(100),
    latitude          FLOAT,
    longitude         FLOAT,
    oil_flow_per_day  FLOAT
);

-- ─────────────────────────────────────────────
-- Таблица для incremental load контроля
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS etl_watermarks (
    table_name   TEXT PRIMARY KEY,
    last_loaded  TIMESTAMP NOT NULL DEFAULT '1970-01-01',
    updated_at   TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO etl_watermarks (table_name, last_loaded) VALUES
    ('production', '1970-01-01'),
    ('well_telemetry', '1970-01-01'),
    ('pump_sensors', '1970-01-01'),
    ('deliveries', '1970-01-01')
ON CONFLICT (table_name) DO NOTHING;

-- ─────────────────────────────────────────────
-- Аналитические витрины (data marts)
-- ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS mart_production (
    date            DATE,
    well_id         INT,
    well_name       TEXT,
    region          TEXT,
    total_oil_ton   NUMERIC(12,2),
    avg_pressure    NUMERIC(8,2),
    avg_temperature NUMERIC(8,2),
    downtime_pct    NUMERIC(6,2),
    energy_kwh      NUMERIC(12,2),
    PRIMARY KEY (date, well_id)
);

CREATE TABLE IF NOT EXISTS mart_failures (
    pump_id          INT,
    well_id          INT,
    failure_date     TIMESTAMP,
    failure_type     TEXT,
    downtime_hours   NUMERIC(5,2),
    avg_temp_24h     NUMERIC(8,2),
    max_vibration_24h NUMERIC(8,2),
    risk_score       NUMERIC(5,2)
);

CREATE TABLE IF NOT EXISTS mart_logistics (
    date             DATE,
    route            TEXT,
    product_type     TEXT,
    total_volume_ton NUMERIC(12,2),
    total_cost_usd   NUMERIC(12,2),
    avg_delay_hours  NUMERIC(6,2),
    cost_per_km      NUMERIC(8,4),
    weather          TEXT,
    driver_id        INT
);
