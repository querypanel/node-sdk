import { describe, expect, it, vi } from "vitest";
import { BigQueryAdapter, type BigQueryClientFn } from "./bigquery";

describe("BigQueryAdapter", () => {
	const createClientFn = (rows: Array<Record<string, unknown>> = []) =>
		vi.fn().mockResolvedValue({ rows, fields: [] }) as BigQueryClientFn;

	describe("statement type (QUE-101)", () => {
		const options = { projectId: "proj", dataset: "sales" };

		it.each(["UPDATE", "DELETE", "DROP_TABLE", "SCRIPT", "INSERT", "MERGE"])(
			"validate() refuses a dry run that reports %s",
			async (statementType) => {
				const clientFn = vi.fn().mockResolvedValue({ rows: [], fields: [], statementType }) as BigQueryClientFn;
				const adapter = new BigQueryAdapter(clientFn, options);
				await expect(adapter.validate("DELETE FROM sales.orders WHERE true")).rejects.toThrow(
					"Only read-only SELECT queries are allowed",
				);
			},
		);

		it("validate() accepts SELECT, and client functions that do not report a type", async () => {
			for (const statementType of ["SELECT", undefined]) {
				const clientFn = vi.fn().mockResolvedValue({ rows: [], fields: [], statementType }) as BigQueryClientFn;
				const adapter = new BigQueryAdapter(clientFn, options);
				await expect(adapter.validate("SELECT 1")).resolves.toBeUndefined();
			}
		});
	});

	describe("wildcard allowedTables", () => {
		it("treats * and <dataset>.* as no filter", async () => {
			for (const allowedTables of [["*"], ["sales.*"]]) {
				const clientFn = createClientFn();
				const adapter = new BigQueryAdapter(clientFn, {
					projectId: "proj",
					dataset: "sales",
					allowedTables,
				});
				await expect(
					adapter.execute("SELECT * FROM sales.orders"),
				).resolves.toBeDefined();
				await adapter.introspect();
				const tablesCall = vi.mocked(clientFn).mock.calls[1][0];
				expect(tablesCall.query).not.toContain("table_name IN");
			}
		});

		it("ignores wildcards for other datasets", async () => {
			const clientFn = createClientFn();
			const adapter = new BigQueryAdapter(clientFn, {
				projectId: "proj",
				dataset: "sales",
				allowedTables: ["other.*", "orders"],
			});
			await expect(
				adapter.execute("SELECT * FROM sales.orders"),
			).resolves.toBeDefined();
			await expect(
				adapter.execute("SELECT * FROM sales.customers"),
			).rejects.toThrow("not in the allowed tables list");
		});
	});

	describe("catalog listing", () => {
		it("listSchemas returns the dataset with its table count", async () => {
			const clientFn = createClientFn([{ table_count: 7 }]);
			const adapter = new BigQueryAdapter(clientFn, {
				projectId: "proj",
				datasetProjectId: "data-proj",
				dataset: "sales",
			});

			await expect(adapter.listSchemas()).resolves.toEqual([
				{ schema: "sales", tableCount: 7 },
			]);
			const call = vi.mocked(clientFn).mock.calls[0][0];
			expect(call.query).toContain(
				"`data-proj.sales.INFORMATION_SCHEMA.TABLES`",
			);
		});

		it("listTables binds a lowercased, escaped LIKE search", async () => {
			const clientFn = createClientFn([
				{ table_schema: "sales", table_name: "Orders", table_type: "BASE TABLE" },
				{ table_schema: "sales", table_name: "orders_v", table_type: "VIEW" },
			]);
			const adapter = new BigQueryAdapter(clientFn, {
				projectId: "proj",
				dataset: "sales",
			});

			const tables = await adapter.listTables({ search: "Or_d", limit: 20 });

			expect(tables).toEqual([
				{ schema: "sales", name: "Orders", type: "table" },
				{ schema: "sales", name: "orders_v", type: "view" },
			]);
			const call = vi.mocked(clientFn).mock.calls[0][0];
			expect(call.query).toContain("WHERE LOWER(table_name) LIKE @search");
			expect(call.query).toContain("LIMIT 20");
			expect(call.params).toEqual({ search: "%or\\_d%" });
		});

		it("listTables returns nothing for another schema", async () => {
			const clientFn = createClientFn();
			const adapter = new BigQueryAdapter(clientFn, {
				projectId: "proj",
				dataset: "sales",
			});
			await expect(adapter.listTables({ schema: "other" })).resolves.toEqual([]);
			expect(clientFn).not.toHaveBeenCalled();
		});
	});
});

describe("BigQueryAdapter field types", () => {
	it("returns types from the result schema", async () => {
		const clientFn = vi.fn().mockResolvedValue({
			rows: [{ n: "12", tags: ["a"] }],
			fields: ["n", "tags"],
			schema: [
				{ name: "n", type: "INT64" },
				{ name: "tags", type: "STRING", mode: "REPEATED" },
			],
		}) as BigQueryClientFn;
		const adapter = new BigQueryAdapter(clientFn, { projectId: "p", dataset: "d" });
		const result = await adapter.execute("SELECT 1");
		expect(result.fieldTypes).toEqual([
			{ name: "n", type: "integer" },
			{ name: "tags", type: "json" },
		]);
	});

	it("omits fieldTypes when the client gives no schema", async () => {
		const clientFn = vi.fn().mockResolvedValue({ rows: [], fields: [] }) as BigQueryClientFn;
		const adapter = new BigQueryAdapter(clientFn, { projectId: "p", dataset: "d" });
		expect((await adapter.execute("SELECT 1")).fieldTypes).toBeUndefined();
	});
});
