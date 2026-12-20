-- Schémas : staging (Spark -> PG) · marts (dbt)
CREATE SCHEMA IF NOT EXISTS staging; CREATE SCHEMA IF NOT EXISTS marts;

-- Référentiel traités (topic treaties_ref)
CREATE TABLE IF NOT EXISTS staging.treaties (
  treaty_id VARCHAR(10) PRIMARY KEY, name TEXT, cover_type TEXT, structure TEXT, line_of_business TEXT,
  cedant TEXT, currency CHAR(3), total_insured_value NUMERIC, cession_pct NUMERIC, retention NUMERIC,
  layer_limit NUMERIC, reinstatements INT, premium NUMERIC, reference_capacity NUMERIC,
  inception_date DATE, expiry_date DATE);

-- Sinistres nettoyés (sortie Spark)
CREATE TABLE IF NOT EXISTS staging.claims_clean (
  claim_id VARCHAR(64) PRIMARY KEY, treaty_id VARCHAR(10), cedant TEXT, line_of_business TEXT,
  region TEXT, city TEXT, latitude DOUBLE PRECISION, longitude DOUBLE PRECISION,
  amount_orig DOUBLE PRECISION, currency CHAR(3), amount_mad DOUBLE PRECISION,
  loss_date DATE, report_date DATE, status TEXT, peril TEXT, event_ts TIMESTAMP,
  dq_flags TEXT,                         -- corrections appliquées (traçabilité)
  ingested_at TIMESTAMP DEFAULT now());

-- Rejets (quarantaine) : payload brut + motif
CREATE TABLE IF NOT EXISTS staging.claims_rejected (
  id BIGSERIAL PRIMARY KEY, payload JSONB, reject_reason TEXT, anomaly_header TEXT, rejected_at TIMESTAMP DEFAULT now());

-- Taux de change (MAD par unité)
CREATE TABLE IF NOT EXISTS staging.fx_rates (currency CHAR(3) PRIMARY KEY, rate_mad NUMERIC);
INSERT INTO staging.fx_rates VALUES ('MAD',1),('EUR',10.8),('USD',9.9) ON CONFLICT DO NOTHING;

-- Métriques qualité par batch Spark (anomalies injectées vs rejetées/corrigées)
CREATE TABLE IF NOT EXISTS staging.dq_metrics (batch_id BIGINT, anomaly TEXT, n_msgs INT, n_rejected INT, n_fixed INT, ts TIMESTAMP DEFAULT now());
