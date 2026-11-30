/**
 * QUE-101: SQL the ClickHouseAdapter runs must never write, and must keep working for
 * users whose profile is already read-only (readonly=1 or 2): ClickHouse refuses to
 * change `readonly` for those users, even to 1.
 * Requires the test ClickHouse on localhost:8124 (docker-compose -f docker-compose.test.yml up -d).
 */

import { type ClickHouseClient, createClient } from "@clickhouse/client";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { ClickHouseAdapter } from "../../src/adapters/clickhouse";

const url = "http://localhost:8124";
const database = "test_db";

const USERS: Array<[label: string, username: string, password: string]> = [
	["a read-write user", "test_user", "test_password"],
	["a readonly=1 user", "qp_ro_level1", "qp_ro_pw"],
	["a readonly=2 user", "qp_ro_level2", "qp_ro_pw"],
];

const WRITES: Array<[label: string, sql: string]> = [
	["INSERT", "INSERT INTO qp_ro_probe VALUES (3)"],
	["INSERT ... SELECT", "INSERT INTO qp_ro_probe SELECT id FROM qp_ro_probe"],
	["ALTER DELETE", "ALTER TABLE qp_ro_probe DELETE WHERE 1"],
	["TRUNCATE", "TRUNCATE TABLE qp_ro_probe"],
	["DROP", "DROP TABLE qp_ro_probe"],
	["CREATE", "CREATE TABLE qp_ro_other (id UInt32) ENGINE = Memory"],
	["OPTIMIZE", "OPTIMIZE TABLE qp_ro_probe"],
	["multi-statement", "SELECT 1; DROP TABLE qp_ro_probe"],
];

describe("read-only customer SQL (ClickHouse)", () => {
	let admin: ClickHouseClient;
	const clients: ClickHouseClient[] = [];

	const probeCount = async () => {
		const result = await admin.query({ query: "SELECT count() AS n FROM qp_ro_probe", format: "JSONEachRow" });
		const [row] = (await result.json()) as Array<{ n: string }>;
		return Number(row?.n);
	};

	beforeAll(async () => {
		admin = createClient({ url, username: "test_user", password: "test_password", database });
		for (const query of [
			"DROP TABLE IF EXISTS qp_ro_probe",
			"CREATE TABLE qp_ro_probe (id UInt32) ENGINE = Memory",
			"INSERT INTO qp_ro_probe VALUES (1), (2)",
			"CREATE SETTINGS PROFILE OR REPLACE qp_ro_profile1 SETTINGS readonly = 1",
			"CREATE SETTINGS PROFILE OR REPLACE qp_ro_profile2 SETTINGS readonly = 2",
			"CREATE USER OR REPLACE qp_ro_level1 IDENTIFIED WITH plaintext_password BY 'qp_ro_pw' SETTINGS PROFILE 'qp_ro_profile1'",
			"CREATE USER OR REPLACE qp_ro_level2 IDENTIFIED WITH plaintext_password BY 'qp_ro_pw' SETTINGS PROFILE 'qp_ro_profile2'",
			// Writes are granted, so only the readonly setting stands between the user and a write.
			`GRANT SELECT ON ${database}.* TO qp_ro_level1, qp_ro_level2`,
			`GRANT INSERT, TRUNCATE, DROP TABLE ON ${database}.qp_ro_probe TO qp_ro_level1, qp_ro_level2`,
		]) {
			await admin.command({ query });
		}
	});

	afterAll(async () => {
		for (const query of [
			"DROP USER IF EXISTS qp_ro_level1, qp_ro_level2",
			"DROP SETTINGS PROFILE IF EXISTS qp_ro_profile1, qp_ro_profile2",
			"DROP TABLE IF EXISTS qp_ro_probe",
		]) {
			await admin.command({ query });
		}
		await Promise.all([admin, ...clients].map((client) => client.close()));
	});

	describe.each(USERS)("as %s", (_label, username, password) => {
		let adapter: ClickHouseAdapter;

		beforeAll(() => {
			const client = createClient({ url, username, password, database });
			clients.push(client);
			adapter = new ClickHouseAdapter((params) => client.query(params), { database });
		});

		it("validates and runs a SELECT", async () => {
			await expect(adapter.validate("SELECT id FROM qp_ro_probe")).resolves.toBeUndefined();
			await expect(adapter.execute("SELECT count() AS n FROM qp_ro_probe")).resolves.toMatchObject({
				rows: [{ n: "2" }],
			});
		});

		it.each(WRITES)("refuses %s and leaves the table unchanged", async (_kind, sql) => {
			await expect(adapter.execute(sql)).rejects.toThrow(/Only (read-only SELECT|one SQL statement)/);
			expect(await probeCount()).toBe(2);
		});

		it("refuses a write the server would only refuse through clickhouse_settings", async () => {
			// readonly=1 rejects SELECT ... SETTINGS readonly=0 server-side; the adapter refuses it first.
			await expect(adapter.execute("SELECT 1 SETTINGS readonly = 0")).rejects.toThrow(/readonly/i);
		});
	});

	// A client function that drops clickhouse_settings gets no readonly from the server, so the
	// adapter's statement check is all that stands between generated SQL and a write.
	describe("with a client function that does not forward clickhouse_settings", () => {
		let adapter: ClickHouseAdapter;

		beforeAll(() => {
			const client = createClient({ url, username: "test_user", password: "test_password", database });
			clients.push(client);
			adapter = new ClickHouseAdapter(
				(params) => client.query({ query: params.query, format: params.format, query_params: params.query_params }),
				{ database },
			);
		});

		it("still runs a SELECT", async () => {
			await expect(adapter.execute("SELECT count() AS n FROM qp_ro_probe")).resolves.toMatchObject({
				rows: [{ n: "2" }],
			});
		});

		it.each(WRITES)("refuses %s before it reaches the server", async (_kind, sql) => {
			await expect(adapter.execute(sql)).rejects.toThrow(/Only (read-only SELECT|one SQL statement)/);
			await expect(adapter.validate(sql)).rejects.toThrow(/Only (read-only SELECT|one SQL statement)/);
			expect(await probeCount()).toBe(2);
		});
	});
});
