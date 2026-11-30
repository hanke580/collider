-- MariaDB: the date string '4294969296-11-21' is stored as 2000-11-21 in strict mode (MDEV-41549)
-- @session 1: setup, controls, trigger
SELECT @@SESSION.sql_mode;
CREATE TABLE d (id INT PRIMARY KEY, x DATE) ENGINE=InnoDB;
-- in-range control
INSERT INTO d VALUES (1, '2000-11-21');
-- controls: years outside 0000..9999 are rejected in strict mode
INSERT INTO d VALUES (2, '10000-11-21');
INSERT INTO d VALUES (3, '4294967295-11-21');
-- trigger: year 4294969296 = 2^32 + 2000
INSERT INTO d VALUES (4, '4294969296-11-21');
SHOW WARNINGS;
COMMIT;
-- @session 2: read back
SELECT * FROM d ORDER BY id;
-- downstream: a predicate and an aggregate see the stored value
SELECT COUNT(*) AS rows_on_2000_11_21, MIN(id) AS first_id, MAX(id) AS last_id FROM d WHERE x = '2000-11-21';
