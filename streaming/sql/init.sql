CREATE TABLE IF NOT EXISTS flow_predictions (
  flow_id TEXT PRIMARY KEY, event_time TIMESTAMP, source_id TEXT,
  prediction INT, proba DOUBLE PRECISION, true_label TEXT);
CREATE TABLE IF NOT EXISTS flow_predictions_naive (
  flow_id TEXT, event_time TIMESTAMP, source_id TEXT,
  prediction INT, proba DOUBLE PRECISION, true_label TEXT);
CREATE TABLE IF NOT EXISTS attack_windows (
  window_start TIMESTAMP, window_end TIMESTAMP, n_flows BIGINT, n_attacks BIGINT,
  PRIMARY KEY (window_start, window_end));
CREATE TABLE IF NOT EXISTS alerts (
  alert_id TEXT PRIMARY KEY, source_id TEXT, window_start TIMESTAMP, n_attacks BIGINT);