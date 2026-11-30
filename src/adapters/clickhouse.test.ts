import { describe, expect, it, vi } from "vitest";
import { ClickHouseAdapter, type ClickHouseClientFn } from "./clickhouse";

describe("ClickHouseAdapter", () => {
	const createMockClientFn = (): ClickHouseClientFn =>
		vi.fn().mockResolvedValue([{ id: 1 }]);

	describe("read-only (QUE-101)", () => {
		/** A server whose user profile has the given `readonly` level. */
		const serverWithReadonly = (level: string) =>
			vi.fn(async (params: { query: string }) =>
				params.query.includes("getSetting('readonly')") ? [{ readonly: level }] : [{ id: 1 }],
			) as unknown as ClickHouseClientFn;
		const generatedSqlCalls = (clientFn: ClickHouseClientFn) =>
			vi
				.mocked(clientFn)
				.mock.calls.map(([params]) => params)
				.filter((params) => !params.query.includes("getSetting('readonly')"));

		it("runs execute() and validate() with readonly=1 when the user can write", async () => {
			const clientFn = serverWithReadonly("0");
			const adapter = new ClickHouseAdapter(clientFn);
			await adapter.execute("SELECT 1");
			await adapter.validate("SELECT 1");
			const calls = generatedSqlCalls(clientFn);
			expect(calls).toHaveLength(2);
			for (const params of calls) {
				expect(params.clickhouse_settings).toMatchObject({ readonly: "1" });
			}
		});

		it.each(["1", "2"])(
			"leaves readonly alone when the user's profile already has readonly=%s (the server refuses to change it)",
			async (level) => {
				const clientFn = serverWithReadonly(level);
				const adapter = new ClickHouseAdapter(clientFn);
				await adapter.execute("SELECT 1");
				await adapter.validate("SELECT 1");
				for (const params of generatedSqlCalls(clientFn)) {
					expect(params.clickhouse_settings?.readonly).toBeUndefined();
				}
			},
		);

		it("asks the server for its readonly level once per adapter", async () => {
			const clientFn = serverWithReadonly("0");
			const adapter = new ClickHouseAdapter(clientFn);
			await Promise.all([adapter.execute("SELECT 1"), adapter.execute("SELECT 2")]);
			await adapter.validate("SELECT 3");
			const probes = vi
				.mocked(clientFn)
				.mock.calls.filter(([params]) => params.query.includes("getSetting('readonly')"));
			expect(probes).toHaveLength(1);
		});

		it.each([
			"DROP TABLE t",
			"INSERT INTO t SELECT * FROM s",
			"SELECT 1; DROP TABLE t",
			"SELECT 1 SETTINGS readonly = 0",
		])("refuses %s in execute() and validate() before calling the client", async (sql) => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn);
			await expect(adapter.execute(sql)).rejects.toThrow(/Only/);
			await expect(adapter.validate(sql)).rejects.toThrow(/Only/);
			expect(clientFn).not.toHaveBeenCalled();
		});

		it("fails closed (readonly=1) when the server's answer is unreadable", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn);
			await adapter.execute("SELECT 1");
			expect(vi.mocked(clientFn).mock.lastCall?.[0].clickhouse_settings).toMatchObject({ readonly: "1" });
		});
	});

	describe("validateQueryTables", () => {
		it("should allow queries to tables in the allowed list", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			await expect(
				adapter.execute("SELECT * FROM analytics.events LIMIT 10"),
			).resolves.toBeDefined();
		});

		it("should reject queries to tables not in the allowed list", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			await expect(
				adapter.execute("SELECT * FROM analytics.other_table LIMIT 10"),
			).rejects.toThrow(
				'Query references table "other_table" which is not in the allowed tables list',
			);
		});

		it("should allow ARRAY JOIN on a column from an allowed table", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			const sql = `SELECT
    rule_id,
    avg(amount_usd) AS avg_amount_usd
FROM analytics.events FINAL
ARRAY JOIN applied_tags AS rule_id
GROUP BY rule_id
LIMIT 100`;

			await expect(adapter.execute(sql)).resolves.toBeDefined();
			expect(clientFn).toHaveBeenCalled();
		});

		it("should allow LEFT ARRAY JOIN on a column from an allowed table", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			const sql = `SELECT
    rule_id
FROM analytics.events
LEFT ARRAY JOIN applied_tags AS rule_id
LIMIT 100`;

			await expect(adapter.execute(sql)).resolves.toBeDefined();
		});

		it("should not treat arrayJoin() function calls as table references", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			const sql = `SELECT
    arrayJoin(applied_tags) AS rule_id
FROM analytics.events
LIMIT 100`;

			await expect(adapter.execute(sql)).resolves.toBeDefined();
		});

		it("should still reject disallowed tables in real JOIN clauses", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				allowedTables: ["events"],
			});

			const sql = `SELECT *
FROM analytics.events ev
JOIN analytics.lookup_rules lr ON ev.rule_id = lr.id
LIMIT 100`;

			await expect(adapter.execute(sql)).rejects.toThrow(
				'Query references table "lookup_rules" which is not in the allowed tables list',
			);
		});
	});

	describe("wildcard allowedTables", () => {
		it("treats * and <database>.* as no filter", async () => {
			for (const allowedTables of [["*"], ["analytics.*"]]) {
				const clientFn = vi.fn().mockResolvedValue([]) as ClickHouseClientFn;
				const adapter = new ClickHouseAdapter(clientFn, {
					database: "analytics",
					allowedTables,
				});
				await expect(
					adapter.execute("SELECT * FROM anything"),
				).resolves.toBeDefined();
				await adapter.introspect();
				for (const [call] of vi.mocked(clientFn).mock.calls) {
					expect(call.query).not.toContain("{tables:Array(String)}");
				}
			}
		});

		it("ignores wildcards for other databases", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, {
				database: "analytics",
				allowedTables: ["other.*", "events"],
			});
			await expect(
				adapter.execute("SELECT * FROM events"),
			).resolves.toBeDefined();
			await expect(adapter.execute("SELECT * FROM users")).rejects.toThrow(
				"not in the allowed tables list",
			);
		});
	});

	describe("catalog listing", () => {
		it("listSchemas returns the bound database with its table count", async () => {
			const clientFn = vi
				.fn()
				.mockResolvedValue([{ table_count: "42" }]) as ClickHouseClientFn;
			const adapter = new ClickHouseAdapter(clientFn, { database: "analytics" });

			await expect(adapter.listSchemas()).resolves.toEqual([
				{ schema: "analytics", tableCount: 42 },
			]);
			const call = vi.mocked(clientFn).mock.calls[0][0];
			expect(call.query).toContain("FROM system.tables");
			expect(call.query_params).toEqual({ db: "analytics" });
		});

		it("listTables binds search and limit and maps engines", async () => {
			const clientFn = vi.fn().mockResolvedValue([
				{ name: "events", engine: "MergeTree" },
				{ name: "events_mv", engine: "MaterializedView" },
				{ name: "events_v", engine: "View" },
			]) as ClickHouseClientFn;
			const adapter = new ClickHouseAdapter(clientFn, { database: "analytics" });

			const tables = await adapter.listTables({ search: "Ev'ents", limit: 10 });

			expect(tables).toEqual([
				{ schema: "analytics", name: "events", type: "table" },
				{ schema: "analytics", name: "events_mv", type: "materialized_view" },
				{ schema: "analytics", name: "events_v", type: "view" },
			]);
			const call = vi.mocked(clientFn).mock.calls[0][0];
			expect(call.query).toContain(
				"positionCaseInsensitive(name, {search:String}) > 0",
			);
			expect(call.query).toContain("LIMIT {limit:UInt32}");
			expect(call.query).not.toContain("Ev'ents");
			expect(call.query_params).toEqual({
				db: "analytics",
				search: "Ev'ents",
				limit: 10,
			});
		});

		it("listTables returns nothing for another schema", async () => {
			const clientFn = createMockClientFn();
			const adapter = new ClickHouseAdapter(clientFn, { database: "analytics" });
			await expect(adapter.listTables({ schema: "other" })).resolves.toEqual([]);
			expect(clientFn).not.toHaveBeenCalled();
		});
	});
});

describe("ClickHouseAdapter field types", () => {
	const jsonResult = (payload: unknown) => ({ json: async () => payload });

	it("keeps the JSONEachRow default so existing client functions see the same request", async () => {
		const clientFn: ClickHouseClientFn = vi.fn().mockResolvedValue([{ id: 1 }]);
		const result = await new ClickHouseAdapter(clientFn).execute("SELECT id");
		expect(vi.mocked(clientFn).mock.calls[0]?.[0].format).toBe("JSONEachRow");
		expect(result).toEqual({ fields: ["id"], rows: [{ id: 1 }] });
	});

	it("returns types from the response meta with the JSON format", async () => {
		const clientFn: ClickHouseClientFn = vi.fn().mockResolvedValue(
			jsonResult({
				meta: [
					{ name: "count()", type: "UInt64" },
					{ name: "day", type: "Date" },
				],
				data: [{ "count()": "18446744073709551615", day: "2026-11-26" }],
				rows: 1,
			}),
		);
		const result = await new ClickHouseAdapter(clientFn, { defaultFormat: "JSON" }).execute(
			"SELECT count(), day",
		);
		// A readonly-level probe runs first (QUE-101); check the statement itself.
		const executeCall = vi.mocked(clientFn).mock.calls.find(([p]) => p.query === "SELECT count(), day");
		expect(executeCall?.[0].format).toBe("JSON");
		expect(result).toEqual({
			fields: ["count()", "day"],
			fieldTypes: [
				{ name: "count()", type: "integer" },
				{ name: "day", type: "date" },
			],
			rows: [{ "count()": "18446744073709551615", day: "2026-11-26" }],
		});
	});

	it("returns fields from meta when there are no rows", async () => {
		const clientFn: ClickHouseClientFn = vi
			.fn()
			.mockResolvedValue(jsonResult({ meta: [{ name: "id", type: "Int32" }], data: [] }));
		const result = await new ClickHouseAdapter(clientFn, { defaultFormat: "JSON" }).execute(
			"SELECT id",
		);
		expect(result.fields).toEqual(["id"]);
		expect(result.fieldTypes).toEqual([{ name: "id", type: "integer" }]);
	});

	it("accepts a client function that returns the parsed JSON payload", async () => {
		const clientFn = vi.fn().mockResolvedValue({
			meta: [{ name: "id", type: "Int32" }],
			data: [{ id: 1 }],
		}) as unknown as ClickHouseClientFn;
		const result = await new ClickHouseAdapter(clientFn, { defaultFormat: "JSON" }).execute(
			"SELECT id",
		);
		expect(result.rows).toEqual([{ id: 1 }]);
		expect(result.fieldTypes).toEqual([{ name: "id", type: "integer" }]);
	});

	it("falls back to row keys when meta is partly malformed, so no column is dropped", async () => {
		const clientFn = vi.fn().mockResolvedValue({
			meta: [{ name: "id", type: "Int32" }, { name: "label" }],
			data: [{ id: 1, label: "a" }],
		}) as unknown as ClickHouseClientFn;
		const result = await new ClickHouseAdapter(clientFn, { defaultFormat: "JSON" }).execute(
			"SELECT id, label",
		);
		expect(result.fields).toEqual(["id", "label"]);
		expect(result.fieldTypes).toBeUndefined();
	});
});
