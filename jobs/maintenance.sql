-- ЛР4, Spark SQL/Iceberg. Подключение к catalog и warehouse задаётся conf/.
SELECT * FROM lake.clean.events.snapshots ORDER BY committed_at DESC;
-- Проверка перед откатом: SELECT * FROM lake.clean.events VERSION AS OF SNAPSHOT_ID;
CALL lake.system.rollback_to_snapshot('clean.events', SNAPSHOT_ID);
CALL lake.system.rewrite_data_files('clean.events');
CALL lake.system.expire_snapshots('clean.events', TIMESTAMP 'EXPIRE_BEFORE');
