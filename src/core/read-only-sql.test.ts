import { describe, expect, it } from "vitest";
import { assertReadOnlyPostgresSql } from "./read-only-sql";

describe("assertReadOnlyPostgresSql", () => {
	it.each([
		"SELECT 1",
		"select id from users limit 10;",
		"  -- leading comment\nSELECT 1;  ",
		"WITH t AS (SELECT id FROM orders) SELECT count(*) FROM t",
		"(SELECT 1) UNION ALL (SELECT 2)",
		"VALUES (1), (2)",
		"SELECT updated_at, created_by, deleted FROM audit",
		'SELECT "update", "delete" FROM events',
		"SELECT 'drop table; insert into x' AS note",
		"SELECT $$ ; delete $$ AS body",
		"SELECT $tag$ ; update $tag$ AS body",
		"SELECT a$b FROM t WHERE x = $1",
		"SELECT 1 /* ; drop /* nested ; */ still comment */",
		"SELECT E'it\\'s; fine' AS s",
		"SELECT EXTRACT(year FROM created_at) FROM orders",
	])("allows %s", (sql) => {
		expect(() => assertReadOnlyPostgresSql(sql)).not.toThrow();
	});

	it.each([
		["UPDATE t SET a = 1", "Only read-only SELECT"],
		["DELETE FROM t", "Only read-only SELECT"],
		["DROP TABLE t", "Only read-only SELECT"],
		["SELECT 1; DROP TABLE t", "Only one SQL statement"],
		["SELECT 1; SELECT 2", "Only one SQL statement"],
		["SELECT 1 -- x\n; DELETE FROM t", "Only one SQL statement"],
		["WITH d AS (DELETE FROM t RETURNING id) SELECT * FROM d", "found DELETE"],
		["WITH u AS (UPDATE t SET a = 1 RETURNING id) SELECT 1", "found UPDATE"],
		["SELECT id INTO copy FROM t", "found INTO"],
		["SELECT id FROM t FOR UPDATE", "found UPDATE"],
		["ANALYZE DELETE FROM t", "Only read-only SELECT"],
		["SET transaction_read_only = off", "Only read-only SELECT"],
		["COMMIT", "Only read-only SELECT"],
		["", "Only read-only SELECT"],
		// With standard_conforming_strings=off the string ends at '\'' and the DROP runs.
		["SELECT '\\''; DROP TABLE t; --'", "Only one SQL statement"],
		// With standard_conforming_strings=on the string is '\' and the DROP runs.
		["SELECT '\\'; DROP TABLE t; --'", "Only one SQL statement"],
		["SELECT 'unterminated", "unterminated"],
		["SELECT 1 /* open", "unterminated"],
	])("refuses %s", (sql, message) => {
		expect(() => assertReadOnlyPostgresSql(sql)).toThrow(message);
	});
});
