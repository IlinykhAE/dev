SET SESSION AUTOCOMMIT TO off;

DELETE FROM vt251121cf119f.members WHERE age > 45;

SELECT node_name, projection_name, deleted_row_count FROM DELETE_VECTORS
	where schema_name like 'VT251121CF119F%';

SELECT max(deleted_row_count) FROM DELETE_VECTORS
	where schema_name like 'VT251121CF119F%';

ROLLBACK;