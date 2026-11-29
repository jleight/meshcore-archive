-- Views over a local copy (or mount) of the archive:
--
--   ARCHIVE=/Volumes/Backups/k8s-prod/meshcore/archive/v1 duckdb -init sql/local.sql
--
-- ARCHIVE is the directory holding messages/. Run from the repository root.

SET VARIABLE meshcore_files = (
    SELECT list(file ORDER BY file)
    FROM glob(getenv('ARCHIVE') || '/messages/*/*.parquet')
);

.read sql/views.sql
