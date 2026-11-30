/**
 * QUE-101: SQL run against a customer Postgres must never write.
 * Requires the test Postgres on localhost:5433 (docker-compose -f docker-compose.test.yml up -d).
 *
 * Two layers are covered:
 * - PostgresAdapter refuses writes and multi-statement SQL before anything reaches the
 *   database, even with a plain (read-write) client function like the README example.
 * - queryReadOnly runs a statement in a READ ONLY transaction over the extended protocol,
 *   so the database itself refuses writes the adapter's checks cannot see (functions).
 */

import { Client } from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { PostgresAdapter, type PostgresClientFn } from "../../src/adapters/postgres";
import { queryReadOnly } from "../../src/adapters/postgres-read-only";

const connection = {
	host: "localhost",
	port: 5433,
	database: "test_db",
	user: "test_user",
	password: "test_password",
};

const WRITES: Array<[string, string]> = [
	["UPDATE", "UPDATE qp_ro_probe SET name = 'pwned'"],
	["DELETE", "DELETE FROM qp_ro_probe"],
	["DROP", "DROP TABLE qp_ro_probe"],
	["multi-statement", "SELECT 1; DROP TABLE qp_ro_probe"],
	["multi-statement after a string", "SELECT 'a;b' AS s; DELETE FROM qp_ro_probe"],
	[
		"writable CTE",
		"WITH gone AS (DELETE FROM qp_ro_probe RETURNING id) SELECT count(*) FROM gone",
	],
	["side-effect function", "SELECT qp_ro_side_effect()"],
	["SELECT INTO", "SELECT id INTO qp_ro_copy FROM qp_ro_probe"],
	["EXPLAIN ANALYZE smuggling", "ANALYZE DELETE FROM qp_ro_probe"],
];

describe("read-only customer SQL (Postgres)", () => {
	let admin: Client;

	const tableState = async () => {
		const exists = await admin.query("SELECT to_regclass('public.qp_ro_probe') IS NOT NULL AS ok");
		if (!exists.rows[0].ok) return "dropped";
		const rows = await admin.query("SELECT id, name FROM qp_ro_probe ORDER BY id");
		return JSON.stringify(rows.rows);
	};

	beforeAll(async () => {
		admin = new Client(connection);
		await admin.connect();
	});

	beforeEach(async () => {
		await admin.query(`
			DROP TABLE IF EXISTS qp_ro_copy;
			DROP TABLE IF EXISTS qp_ro_probe;
			CREATE TABLE qp_ro_probe (id int PRIMARY KEY, name text NOT NULL);
			INSERT INTO qp_ro_probe VALUES (1, 'alpha'), (2, 'beta');
			CREATE OR REPLACE FUNCTION qp_ro_side_effect() RETURNS int LANGUAGE sql AS
				$$ DELETE FROM qp_ro_probe RETURNING 1 $$;
		`);
	});

	afterAll(async () => {
		await admin.query("DROP TABLE IF EXISTS qp_ro_copy; DROP TABLE IF EXISTS qp_ro_probe; DROP FUNCTION IF EXISTS qp_ro_side_effect()");
		await admin.end();
	});

	describe("queryReadOnly (the database enforces it)", () => {
		let client: Client;
		let clientFn: PostgresClientFn;

		beforeAll(async () => {
			client = new Client(connection);
			await client.connect();
			clientFn = (sql, params) => queryReadOnly(client, sql, params);
		});

		afterAll(async () => {
			await client.end();
		});

		it.each(WRITES)("refuses %s and leaves the table unchanged", async (_label, sql) => {
			const before = await tableState();
			await expect(clientFn(sql)).rejects.toThrow();
			expect(await tableState()).toBe(before);
			// The failed transaction was rolled back: the same connection keeps working.
			await expect(clientFn("SELECT 1 AS ok")).resolves.toMatchObject({ rows: [{ ok: 1 }] });
		});

		it("cannot switch its own transaction back to read-write", async () => {
			await expect(
				clientFn("SELECT set_config('transaction_read_only', 'off', false), qp_ro_side_effect()"),
			).rejects.toThrow();
			expect(await tableState()).toBe(JSON.stringify([{ id: 1, name: "alpha" }, { id: 2, name: "beta" }]));
		});

		it("runs SELECT and WITH, with and without params", async () => {
			await expect(clientFn("SELECT name FROM qp_ro_probe WHERE id = $1", [2])).resolves.toMatchObject({
				rows: [{ name: "beta" }],
				fields: [{ name: "name" }],
			});
			await expect(
				clientFn("WITH t AS (SELECT id FROM qp_ro_probe) SELECT count(*)::int AS n FROM t;"),
			).resolves.toMatchObject({ rows: [{ n: 2 }] });
		});
	});

	describe("PostgresAdapter with a plain read-write client function", () => {
		let client: Client;
		let adapter: PostgresAdapter;

		beforeAll(async () => {
			client = new Client(connection);
			await client.connect();
			// Same shape as the README example: no transaction, no read-only role.
			adapter = new PostgresAdapter(async (sql, params) => {
				const result = await client.query(sql, params);
				return { rows: result.rows, fields: result.fields.map((f) => ({ name: f.name })) };
			});
		});

		afterAll(async () => {
			await client.end();
		});

		it.each(WRITES.filter(([label]) => label !== "side-effect function"))(
			"refuses %s in validate() and execute() and leaves the table unchanged",
			async (_label, sql) => {
				const before = await tableState();
				await expect(adapter.validate(sql)).rejects.toThrow();
				await expect(adapter.execute(sql)).rejects.toThrow();
				expect(await tableState()).toBe(before);
			},
		);

		it("does not let a backslash string hide a table from allowedTables", async () => {
			const restricted = new PostgresAdapter(
				async (sql, params) => {
					const result = await client.query(sql, params);
					return { rows: result.rows, fields: result.fields.map((f) => ({ name: f.name })) };
				},
				{ allowedTables: ["qp_ro_probe"] },
			);
			const sql = "SELECT '\\' AS a, (SELECT email FROM users LIMIT 1) AS leaked -- '\nFROM qp_ro_probe LIMIT 1";
			await expect(restricted.execute(sql)).rejects.toThrow("ambiguous");
		});

		it("still validates and runs SELECT and WITH", async () => {
			const sql = "WITH t AS (SELECT id, name FROM qp_ro_probe) SELECT name FROM t WHERE id = $1";
			await expect(adapter.validate(sql, { "1": 1 })).resolves.toBeUndefined();
			await expect(adapter.execute(sql, { "1": 1 })).resolves.toMatchObject({ rows: [{ name: "alpha" }] });
		});
	});
});
