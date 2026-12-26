CREATE TYPE mood AS ENUM ('low', 'high');
CREATE TABLE plain AS SELECT 1::INTEGER AS id, 2::HUGEINT AS big, 1.5::DECIMAL(10, 2) AS paid, ['a']::VARCHAR[] AS tags, {'city': 'x', 'zip': 1} AS address, uuid() AS key, 'ab'::BLOB AS bytes, INTERVAL 1 DAY AS span, now() AS at, 'low'::mood AS mood;
CREATE VIEW seen AS SELECT id, big, tags, bytes FROM plain;
COPY (SELECT * EXCLUDE (mood) FROM plain) TO '$DIR/file.parquet' (FORMAT PARQUET);
INSTALL ducklake;
LOAD ducklake;
ATTACH 'ducklake:$DIR/lake.ducklake' AS lk (DATA_PATH '$DIR/lake/');
CREATE TABLE lk.main.plain AS SELECT id, paid, tags, address, bytes FROM plain;
