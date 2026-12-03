CREATE TABLE IF NOT EXISTS readings (
    datetime            TIMESTAMP PRIMARY KEY,
    co                  DOUBLE PRECISION,
    pt08_s1_co          DOUBLE PRECISION,
    nmhc_gt             DOUBLE PRECISION,
    c6h6                DOUBLE PRECISION,
    pt08_s2_nmhc        DOUBLE PRECISION,
    nox                 DOUBLE PRECISION,
    pt08_s3_nox         DOUBLE PRECISION,
    no2                 DOUBLE PRECISION,
    pt08_s4_no2         DOUBLE PRECISION,
    pt08_s5_o3          DOUBLE PRECISION,
    temperature         DOUBLE PRECISION,
    relative_humidity   DOUBLE PRECISION,
    absolute_humidity   DOUBLE PRECISION,
    year                INTEGER NOT NULL,
    month               INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_readings_year_month ON readings (year, month);

CREATE TABLE IF NOT EXISTS gold_hourly_profile (
    hour                    INTEGER PRIMARY KEY,
    readings                INTEGER,
    avg_co                  DOUBLE PRECISION,
    max_co                  DOUBLE PRECISION,
    avg_no2                 DOUBLE PRECISION,
    max_no2                 DOUBLE PRECISION,
    avg_nox                 DOUBLE PRECISION,
    avg_c6h6                DOUBLE PRECISION,
    avg_temperature         DOUBLE PRECISION,
    avg_relative_humidity   DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS gold_daily_summary (
    date                    DATE PRIMARY KEY,
    readings                INTEGER,
    avg_co                  DOUBLE PRECISION,
    max_co                  DOUBLE PRECISION,
    avg_no2                 DOUBLE PRECISION,
    max_no2                 DOUBLE PRECISION,
    avg_c6h6                DOUBLE PRECISION,
    avg_temperature         DOUBLE PRECISION,
    min_temperature         DOUBLE PRECISION,
    max_temperature         DOUBLE PRECISION,
    avg_relative_humidity   DOUBLE PRECISION,
    alerts                  INTEGER
);

CREATE TABLE IF NOT EXISTS gold_alerts (
    datetime    TIMESTAMP NOT NULL,
    rule        TEXT NOT NULL,
    pollutant   TEXT NOT NULL,
    value       DOUBLE PRECISION,
    threshold   DOUBLE PRECISION,
    PRIMARY KEY (datetime, rule)
);
CREATE INDEX IF NOT EXISTS idx_alerts_pollutant ON gold_alerts (pollutant);

CREATE OR REPLACE VIEW vw_monthly_summary AS
SELECT year,
       month,
       COUNT(*)                         AS readings,
       ROUND(AVG(co)::numeric, 2)       AS avg_co,
       ROUND(MAX(co)::numeric, 2)       AS max_co,
       ROUND(AVG(no2)::numeric, 1)      AS avg_no2,
       ROUND(MAX(no2)::numeric, 1)      AS max_no2,
       ROUND(AVG(temperature)::numeric, 1) AS avg_temperature
FROM readings
GROUP BY year, month
ORDER BY year, month;

CREATE OR REPLACE VIEW vw_alerts_by_month AS
SELECT date_trunc('month', datetime)::date AS month,
       rule,
       COUNT(*)                            AS alerts,
       ROUND(MAX(value)::numeric, 1)       AS max_value
FROM gold_alerts
GROUP BY 1, 2
ORDER BY 1, 2;
