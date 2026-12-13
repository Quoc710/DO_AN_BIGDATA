-- Muc 1 (V2): them tim kiem toan van cua PostgreSQL (tsvector + GIN) tren bang log_q 5 trieu dong.
-- Cau hinh 'simple' (khong stemming, khong stop word) de gan voi analyzer mac dinh cua Elasticsearch.
\set ON_ERROR_STOP on
\timing on
ALTER TABLE log_q ADD COLUMN msg_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', message)) STORED;
CREATE INDEX log_q_msg_tsv ON log_q USING gin (msg_tsv);
SET max_parallel_maintenance_workers = 0;  -- shm mac dinh 64MB cua Docker khong du cho VACUUM song song
VACUUM ANALYZE log_q;
SELECT indexrelname AS chi_muc, pg_size_pretty(pg_relation_size(indexrelid)) AS kich_thuoc
FROM pg_stat_user_indexes WHERE relname = 'log_q' ORDER BY 1;
SELECT count(*) AS so_dong, pg_size_pretty(pg_table_size('log_q')) AS bang, pg_size_pretty(pg_indexes_size('log_q')) AS chi_muc FROM log_q;
