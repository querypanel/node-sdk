import { describe, expect, it } from "vitest";
import { assertReadOnlyClickHouseSql, assertReadOnlyPostgresSql } from "./read-only-sql";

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
		// Unreserved keywords are legal unquoted column names; they cannot write inside a SELECT.
		"SELECT copy, call, merge FROM ads",
		"SELECT t.update, t.delete, t.insert, t.drop, t.alter, t.truncate FROM audit t",
		"SELECT substring(name FROM 1 FOR 3) FROM users",
		"SELECT coalesce(update, 0), max(delete) FROM audit",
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
		["SELECT id FROM t FOR UPDATE", "found FOR UPDATE"],
		["SELECT id FROM t FOR NO KEY UPDATE", "found FOR NO"],
		["SELECT id FROM t FOR SHARE", "found FOR SHARE"],
		["WITH i AS (INSERT INTO t VALUES (1) RETURNING id) SELECT id FROM i", "found INSERT"],
		["WITH m AS MATERIALIZED (DELETE FROM t RETURNING id) SELECT id FROM m", "found DELETE"],
		["WITH m AS (MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE RETURNING t.id) SELECT 1", "found MERGE"],
		["WITH m AS NOT MATERIALIZED (UPDATE t SET a = 1 RETURNING id) SELECT 1", "found UPDATE"],
		["WITH s AS (SELECT 1), d AS (DELETE FROM t RETURNING id) SELECT 1", "found DELETE"],
		["SELECT id FROM t FOR KEY SHARE", "found FOR KEY"],
		["(DELETE FROM t)", "Only read-only SELECT"],
		["ANALYZE DELETE FROM t", "Only read-only SELECT"],
		["SET transaction_read_only = off", "Only read-only SELECT"],
		["COMMIT", "Only read-only SELECT"],
		["", "Only read-only SELECT"],
		// Read one way the string hides a DROP; the server may read it the other way.
		["SELECT '\\''; DROP TABLE t; --'", "ambiguous"],
		["SELECT '\\'; DROP TABLE t; --'", "ambiguous"],
		["SELECT 'unterminated", "unterminated"],
		["SELECT 1 /* open", "unterminated"],
	])("refuses %s", (sql, message) => {
		expect(() => assertReadOnlyPostgresSql(sql)).toThrow(message);
	});
});

describe("assertReadOnlyClickHouseSql", () => {
	it.each([
		"SELECT 1",
		"select count() from events;",
		"WITH 1 AS x SELECT x",
		"(SELECT 1) UNION ALL (SELECT 2)",
		"SELECT update, delete, insert, drop, truncate FROM audit",
		"SELECT `into`, \"settings\" FROM t",
		"SELECT 'insert into t; drop table t' AS note",
		"SELECT 'it\\'s; readonly' AS s",
		// ClickHouse always reads \\' as an escaped quote: this is one string.
		"SELECT 'a\\'; DROP TABLE t; --'",
		"SELECT 1 # comment ; DROP TABLE t",
		"SELECT 1 /* ; drop /* nested */ */",
		"SELECT * FROM t SETTINGS max_threads = 4",
		"SELECT * FROM t WHERE tenant = {tenant:String}",
	])("allows %s", (sql) => {
		expect(() => assertReadOnlyClickHouseSql(sql)).not.toThrow();
	});

	it.each([
		["INSERT INTO t SELECT * FROM s", "Only read-only SELECT"],
		["ALTER TABLE t DELETE WHERE 1", "Only read-only SELECT"],
		["TRUNCATE TABLE t", "Only read-only SELECT"],
		["DROP TABLE t", "Only read-only SELECT"],
		["CREATE TABLE t (id UInt8) ENGINE = Memory", "Only read-only SELECT"],
		["OPTIMIZE TABLE t FINAL", "Only read-only SELECT"],
		["SYSTEM DROP DNS CACHE", "Only read-only SELECT"],
		["SET readonly = 0", "Only read-only SELECT"],
		["SELECT 1; DROP TABLE t", "Only one SQL statement"],
		["SELECT 'a\\\\'; DROP TABLE t", "Only one SQL statement"],
		["SELECT * FROM t INTO OUTFILE 'x.csv'", "found INTO"],
		["SELECT 1 SETTINGS readonly = 0", "found SETTINGS readonly"],
		["SELECT 1 SETTINGS max_threads = 1, readonly = 0", "found SETTINGS readonly"],
		["", "Only read-only SELECT"],
	])("refuses %s", (sql, message) => {
		expect(() => assertReadOnlyClickHouseSql(sql)).toThrow(message);
	});
});
