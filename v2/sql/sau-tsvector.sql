-- Phan con lai cua tsvector.sql sau khi VACUUM song song bi loi shm (ALTER TABLE va CREATE INDEX da xong).
\set ON_ERROR_STOP on
\timing on
SET max_parallel_maintenance_workers = 0;
VACUUM ANALYZE log_q;
SELECT indexrelname AS chi_muc, pg_size_pretty(pg_relation_size(indexrelid)) AS kich_thuoc
FROM pg_stat_user_indexes WHERE relname = 'log_q' ORDER BY 1;
SELECT count(*) AS so_dong, pg_size_pretty(pg_table_size('log_q')) AS bang, pg_size_pretty(pg_indexes_size('log_q')) AS chi_muc FROM log_q;
