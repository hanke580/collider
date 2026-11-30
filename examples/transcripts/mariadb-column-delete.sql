-- MariaDB: COLUMN_DELETE with column number 2^32 + 1 removes stored dynamic column 1 (MDEV-41572)
-- @session 1: setup, controls, trigger
SELECT @@SESSION.sql_mode;
CREATE TABLE t (id INT PRIMARY KEY, doc BLOB) ENGINE=InnoDB;
INSERT INTO t VALUES (1, COLUMN_CREATE(1, 'a', 2, 'b')), (2, COLUMN_CREATE(1, 'a', 2, 'b')), (3, COLUMN_CREATE(1, 'a', 2, 'b'));
SELECT id, COLUMN_LIST(doc) AS columns, COLUMN_GET(doc, 1 AS CHAR) AS c1, COLUMN_GET(doc, 2 AS CHAR) AS c2 FROM t;
-- in-range control: deleting column 2 removes column 2
UPDATE t SET doc = COLUMN_DELETE(doc, 2) WHERE id = 1;
-- controls: column numbers above the documented maximum 65535 are rejected
UPDATE t SET doc = COLUMN_DELETE(doc, 65536) WHERE id = 2;
UPDATE t SET doc = COLUMN_DELETE(doc, 4294967295) WHERE id = 2;
-- control: a column that does not exist changes nothing
UPDATE t SET doc = COLUMN_DELETE(doc, 3) WHERE id = 2;
-- trigger: 4294967297 = 2^32 + 1
UPDATE t SET doc = COLUMN_DELETE(doc, 4294967297) WHERE id = 3;
SHOW WARNINGS;
COMMIT;
-- @session 2: read back
SELECT id, COLUMN_LIST(doc) AS columns, COLUMN_GET(doc, 1 AS CHAR) AS c1, COLUMN_GET(doc, 2 AS CHAR) AS c2, COLUMN_JSON(doc) AS json FROM t;
-- downstream: rows that still have column 1
SELECT COUNT(*) AS rows_with_column_1 FROM t WHERE COLUMN_EXISTS(doc, 1);
