import { beforeEach, describe, expect, it, type Mock, vi } from "vitest";
import type { QueryEngine } from "../core/query-engine";
import { createMockQueryPanelApi } from "../test-utils";
import { modifyChart } from "./modify";

describe("routes/modify", () => {
	let mockClient: ReturnType<typeof createMockQueryPanelApi>;
	let mockQueryEngine: QueryEngine & {
		validateAndExecute: Mock<QueryEngine["validateAndExecute"]>;
		getDefaultDatabase: Mock<QueryEngine["getDefaultDatabase"]>;
	};

	beforeEach(() => {
		mockClient = createMockQueryPanelApi({
			post: vi.fn(),
			getDefaultTenantId: vi.fn(() => "default-tenant"),
		});

		mockQueryEngine = {
			getDefaultDatabase: vi.fn(() => "default-db"),
			getDatabaseMetadata: vi.fn((name) =>
				name === "default-db" || name === "test-db" || name === "analytics"
					? { name, dialect: "postgres" }
					: undefined,
			),
			mapGeneratedParams: vi.fn((params) => {
				const record: Record<string, any> = {};
				params.forEach((p: any) => {
					record[p.name] = p.value;
				});
				return record;
			}),
			validateAndExecute: vi.fn(),
		} as unknown as typeof mockQueryEngine;
	});

	describe("modifyChart", () => {
		describe("visualization-only modifications", () => {
			it("should modify chart type without regenerating SQL", async () => {
				const executionResult = {
					rows: [
						{ country: "US", revenue: 1000 },
						{ country: "UK", revenue: 800 },
					],
					fields: ["country", "revenue"],
					executedSql: "SELECT 1",
				};

				const chartResponse = {
					chart: {
						mark: "bar",
						encoding: {
							x: { field: "country" },
							y: { field: "revenue" },
						},
					},
					notes: null,
				};

				mockQueryEngine.validateAndExecute.mockResolvedValue(executionResult);
				mockClient.post.mockResolvedValueOnce(chartResponse);

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT country, revenue FROM sales GROUP BY country",
						question: "revenue by country",
						database: "test-db",
						vizModifications: {
							chartType: "bar",
							xAxis: { field: "country" },
							yAxis: { field: "revenue", aggregate: "sum" },
						},
					},
					{ tenantId: "tenant-1" },
				);

				// SQL should not have changed
				expect(result.sql).toBe(
					"SELECT country, revenue FROM sales GROUP BY country",
				);
				expect(result.modified.sqlChanged).toBe(false);
				expect(result.modified.vizChanged).toBe(true);
				expect(result.rows).toEqual(executionResult.rows);
				expect(result.chart.vegaLiteSpec).toMatchObject({
					mark: "bar",
					data: { values: executionResult.rows },
				});

				// Should NOT have called /query endpoint
				expect(mockClient.post).toHaveBeenCalledTimes(1);
				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.objectContaining({
						encoding_hints: {
							chartType: "bar",
							xAxis: { field: "country" },
							yAxis: { field: "revenue", aggregate: "sum" },
						},
					}),
					"tenant-1",
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should include all viz modification hints", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ x: 1, y: 2, series: "A" }],
					fields: ["x", "y", "series"],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: { mark: "area" },
					notes: null,
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM data",
						question: "test",
						database: "test-db",
						vizModifications: {
							chartType: "area",
							xAxis: { field: "x", timeUnit: "month" },
							yAxis: [
								{ field: "y1", aggregate: "sum" },
								{ field: "y2", aggregate: "avg" },
							],
							series: { field: "category" },
							stacking: "stacked",
							limit: 100,
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.objectContaining({
						encoding_hints: {
							chartType: "area",
							xAxis: { field: "x", timeUnit: "month" },
							yAxis: [
								{ field: "y1", aggregate: "sum" },
								{ field: "y2", aggregate: "avg" },
							],
							series: { field: "category" },
							stacking: "stacked",
							limit: 100,
						},
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});
		});

		describe("SQL modifications", () => {
			it("should use customSql directly without calling query endpoint", async () => {
				const customSql =
					"SELECT country, SUM(revenue) FROM orders WHERE status = 'completed' GROUP BY country";

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ country: "US", revenue: 500 }],
					fields: ["country", "revenue"],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: { mark: "bar" },
					notes: null,
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders", // original SQL
						question: "revenue by country",
						database: "test-db",
						sqlModifications: {
							customSql,
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.sql).toBe(customSql);
				expect(result.modified.sqlChanged).toBe(true);
				expect(result.params).toEqual({});

				// Should NOT have called /query endpoint (only /chart)
				expect(mockClient.post).toHaveBeenCalledTimes(1);
				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.any(Object),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should regenerate SQL with time granularity hints", async () => {
				const queryResponse = {
					success: true,
					sql: "SELECT DATE_TRUNC('month', created_at) as month, SUM(revenue) FROM orders GROUP BY 1",
					params: [],
					dialect: "postgres",
					rationale: "Grouped by month as requested",
					queryId: "query-456",
				};

				mockClient.post
					.mockResolvedValueOnce(queryResponse)
					.mockResolvedValueOnce({
						chart: { mark: "line" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ month: "2024-01", revenue: 1000 }],
					fields: ["month", "revenue"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT created_at, revenue FROM orders",
						question: "revenue over time",
						database: "test-db",
						sqlModifications: {
							timeGranularity: "month",
						},
					},
					{ tenantId: "tenant-1" },
				);

				// Should have called /v2/query with modified question
				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question: "revenue over time (group results by month)",
						previous_sql: "SELECT created_at, revenue FROM orders",
					}),
					"tenant-1",
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);

				expect(result.sql).toBe(queryResponse.sql);
				expect(result.modified.sqlChanged).toBe(true);
				expect(result.queryId).toBe("query-456");
			});

			it("should regenerate SQL with date range hints", async () => {
				const queryResponse = {
					success: true,
					sql: "SELECT * FROM orders WHERE created_at BETWEEN '2024-01-01' AND '2024-12-31'",
					params: [],
					dialect: "postgres",
				};

				mockClient.post
					.mockResolvedValueOnce(queryResponse)
					.mockResolvedValueOnce({
						chart: { mark: "bar" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							dateRange: { from: "2024-01-01", to: "2024-12-31" },
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question:
							"show orders (change date range to 2024-01-01 through 2024-12-31)",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should include additional instructions in modified question", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders WHERE status != 'cancelled'",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "bar" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "exclude cancelled orders",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question: "show orders (exclude cancelled orders)",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should combine multiple SQL modification hints", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "line" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "revenue",
						database: "test-db",
						sqlModifications: {
							timeGranularity: "week",
							dateRange: { from: "2024-01-01" },
							additionalInstructions: "only completed orders",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question:
							"revenue (group results by week, change start date to 2024-01-01, only completed orders)",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});
		});

		describe("combined modifications", () => {
			it("should apply both SQL and viz modifications", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT month, SUM(revenue) FROM orders GROUP BY month",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "area" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ month: "Jan", revenue: 100 }],
					fields: ["month", "revenue"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "revenue over time",
						database: "test-db",
						sqlModifications: {
							timeGranularity: "month",
						},
						vizModifications: {
							chartType: "area",
							stacking: "stacked",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.modified.sqlChanged).toBe(true);
				expect(result.modified.vizChanged).toBe(true);

				// Should call /query first
				expect(mockClient.post).toHaveBeenNthCalledWith(
					1,
					"/v2/query",
					expect.any(Object),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);

				// Then /chart with viz hints
				expect(mockClient.post).toHaveBeenNthCalledWith(
					2,
					"/chart",
					expect.objectContaining({
						encoding_hints: {
							chartType: "area",
							stacking: "stacked",
						},
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});
		});

		describe("VizSpec chart type", () => {
			it("should use /vizspec endpoint when chartType is vizspec", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ country: "US", revenue: 1000 }],
					fields: ["country", "revenue"],
				});

				mockClient.post.mockResolvedValueOnce({
					spec: {
						version: "1.0",
						kind: "chart",
						encoding: {
							chartType: "bar",
							x: { field: "country" },
							y: { field: "revenue" },
						},
					},
					notes: null,
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT country, revenue FROM sales",
						question: "revenue by country",
						database: "test-db",
						vizModifications: {
							chartType: "bar",
						},
					},
					{
						tenantId: "tenant-1",
						chartType: "vizspec",
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/vizspec",
					expect.objectContaining({
						encoding_hints: { chartType: "bar" },
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);

				expect(result.chart.specType).toBe("vizspec");
				expect(result.chart.vizSpec).toBeDefined();
			});

			it("should pass kind hints to /vizspec endpoint", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ country: "US", revenue: 1000 }],
					fields: ["country", "revenue"],
				});

				mockClient.post.mockResolvedValueOnce({
					spec: {
						version: "1.0",
						kind: "table",
						encoding: {
							columns: [{ field: "country" }, { field: "revenue" }],
						},
					},
					notes: null,
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT country, revenue FROM sales",
						question: "revenue by country",
						database: "test-db",
						vizModifications: {
							kind: "table",
						},
					},
					{
						tenantId: "tenant-1",
						chartType: "vizspec",
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/vizspec",
					expect.objectContaining({
						encoding_hints: { kind: "table" },
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});
		});

		describe("edge cases", () => {
			it("should handle empty rows", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [],
					fields: ["id"],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: {
						mark: "bar",
						encoding: {
							x: { field: "id", type: "nominal" },
							y: { aggregate: "count" },
						},
						data: { values: [] },
					},
					notes: "Empty result chart",
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM empty_table",
						question: "show data",
						database: "test-db",
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.rows).toEqual([]);
				expect(result.chart.notes).toBe("Empty result chart");
				expect(result.chart.vegaLiteSpec).toMatchObject({
					mark: "bar",
					data: { values: [] },
				});

				// Should still call chart generation for empty results
				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.objectContaining({
						fields: ["id"],
						rows: [],
					}),
					"tenant-1",
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should throw error if no database specified and no default", async () => {
				mockQueryEngine.getDefaultDatabase.mockReturnValue(undefined);

				await expect(
					modifyChart(
						mockClient,
						mockQueryEngine,
						{
							sql: "SELECT 1",
							question: "test",
							database: undefined as any,
						},
						{ tenantId: "tenant-1" },
					),
				).rejects.toThrow("No database specified");
			});

			it("should throw error if no tenant ID available", async () => {
				mockClient.getDefaultTenantId.mockReturnValue(undefined);

				await expect(
					modifyChart(mockClient, mockQueryEngine, {
						sql: "SELECT 1",
						question: "test",
						database: "test-db",
					}),
				).rejects.toThrow("tenantId is required");
			});

			it("should use default tenant ID from client", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [],
					fields: [],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: { mark: "bar" },
					notes: null,
				});

				await modifyChart(mockClient, mockQueryEngine, {
					sql: "SELECT 1",
					question: "test",
					database: "test-db",
				});

				expect(mockClient.getDefaultTenantId).toHaveBeenCalled();
			});

			it("should detect SQL change correctly", async () => {
				const originalSql = "SELECT * FROM orders";
				const newSql = "SELECT * FROM orders WHERE status = 'active'";

				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: newSql,
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: originalSql,
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "only active",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.modified.sqlChanged).toBe(true);
			});

			it("should set sqlChanged to false when regenerated SQL matches original", async () => {
				const sql = "SELECT * FROM orders";

				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql, // Same as original
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql,
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "try something",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.modified.sqlChanged).toBe(false);
			});
		});

		describe("v2 pipeline question format", () => {
			it("should send only modification hints for v2 when querypanelSessionId is provided", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders WHERE created_at >= '2024-01-01'",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "bar" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							dateRange: { from: "2024-01-01", to: "2024-12-31" },
						},
					},
					{
						tenantId: "tenant-1",
						pipeline: "v2",
						querypanelSessionId: "qp-session-1",
					},
				);

				// v2: question should be ONLY the hints, not "show orders (change date range...)"
				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question: "change date range to 2024-01-01 through 2024-12-31",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should combine multiple v2 hints without original question when querypanelSessionId is provided", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "line" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "revenue over time",
						database: "test-db",
						sqlModifications: {
							timeGranularity: "week",
							dateRange: { from: "2024-01-01", to: "2024-06-30" },
							additionalInstructions: "only completed orders",
						},
					},
					{
						tenantId: "tenant-1",
						pipeline: "v2",
						querypanelSessionId: "qp-session-2",
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question: "group results by week, change date range to 2024-01-01 through 2024-06-30, only completed orders",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should include original question for v2 when querypanelSessionId is not provided", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders WHERE created_at >= '2024-01-01'",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "bar" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "show orders",
						database: "test-db",
						sqlModifications: {
							dateRange: { from: "2024-01-01", to: "2024-12-31" },
						},
					},
					{ tenantId: "tenant-1", pipeline: "v2" },
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						question:
							"show orders (change date range to 2024-01-01 through 2024-12-31)",
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("rejects removed pipeline v1 instead of calling POST /query", async () => {
				await expect(
					modifyChart(
						mockClient,
						mockQueryEngine,
						{
							sql: "SELECT * FROM orders",
							question: "show orders",
							database: "test-db",
							sqlModifications: {
								additionalInstructions: "exclude cancelled",
							},
						},
						{ tenantId: "tenant-1", pipeline: "v1" as "v2" },
					),
				).rejects.toThrow(/POST \/v2\/query/);

				expect(mockClient.post).not.toHaveBeenCalled();
			});
		});

		describe("parameters handling", () => {
			it("should preserve and map parameters from query response", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders WHERE status = $1",
						params: [{ name: "status", value: "active" }],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "active orders",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "only active",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.params).toEqual({ status: "active" });
				expect(result.paramMetadata).toEqual([
					{ name: "status", value: "active" },
				]);
			});

			it("should override generated date params with exact requested date range", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT * FROM orders WHERE created_at >= {start_date:DateTime} AND created_at < {end_date:DateTime}",
						params: [
							{ name: "start_date", value: "2024-01-01 00:00:00" },
							{ name: "end_date", value: "2024-02-01 00:00:00" },
						],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "orders by date",
						database: "test-db",
						sqlModifications: {
							dateRange: { from: "2024-01-01", to: "2024-01-31" },
						},
					},
					{ tenantId: "tenant-1", pipeline: "v2" },
				);

				expect(result.params).toEqual({
					start_date: "2024-01-01 00:00:00",
					end_date: "2024-01-31 23:59:59",
				});
				expect(result.paramMetadata).toEqual([
					{ name: "start_date", value: "2024-01-01 00:00:00" },
					{ name: "end_date", value: "2024-01-31 23:59:59" },
				]);
				expect(mockQueryEngine.validateAndExecute).toHaveBeenCalledWith(
					expect.any(String),
					{
						start_date: "2024-01-01 00:00:00",
						end_date: "2024-01-31 23:59:59",
					},
					"test-db",
					"tenant-1",
				);
			});

			it("should clear params when using customSql", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: { mark: "table" },
					notes: null,
				});

				const result = await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders WHERE status = $1",
						question: "orders",
						database: "test-db",
						params: { status: "pending" },
						sqlModifications: {
							customSql: "SELECT * FROM orders WHERE status = 'active'",
						},
					},
					{ tenantId: "tenant-1" },
				);

				expect(result.params).toEqual({});
				expect(result.paramMetadata).toEqual([]);
			});
		});

		describe("options handling", () => {
			it("should pass maxRetry to query endpoint", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT 1",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT 1",
						question: "test",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "test",
						},
					},
					{
						tenantId: "tenant-1",
						maxRetry: 3,
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.objectContaining({
						max_retry: 3,
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should pass chartMaxRetries to chart endpoint", async () => {
				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});
				mockClient.post.mockResolvedValueOnce({
					chart: { mark: "table" },
					notes: null,
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT 1",
						question: "test",
						database: "test-db",
					},
					{
						tenantId: "tenant-1",
						chartMaxRetries: 5,
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.objectContaining({
						max_retries: 5,
					}),
					expect.any(String),
					undefined,
					undefined,
					undefined,
					expect.any(String),
				);
			});

			it("should pass userId and scopes to endpoints", async () => {
				mockClient.post
					.mockResolvedValueOnce({
						success: true,
						sql: "SELECT 1",
						params: [],
						dialect: "postgres",
					})
					.mockResolvedValueOnce({
						chart: { mark: "table" },
						notes: null,
					});

				mockQueryEngine.validateAndExecute.mockResolvedValue({ executedSql: "SELECT 1",
					rows: [{ id: 1 }],
					fields: ["id"],
				});

				await modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT 1",
						question: "test",
						database: "test-db",
						sqlModifications: {
							additionalInstructions: "test",
						},
					},
					{
						tenantId: "tenant-1",
						userId: "user-123",
						scopes: ["read", "write"],
					},
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/v2/query",
					expect.any(Object),
					"tenant-1",
					"user-123",
					["read", "write"],
					undefined,
					expect.any(String),
				);

				expect(mockClient.post).toHaveBeenCalledWith(
					"/chart",
					expect.any(Object),
					"tenant-1",
					"user-123",
					["read", "write"],
					undefined,
					expect.any(String),
				);
			});
		});
	});

	describe("lightweight mode (pinned chart controls)", () => {
		const execution = { rows: [{ id: 1 }], fields: ["id"], executedSql: "SELECT 1" };
		const options = { tenantId: "tenant-1", lightweight: true };

		beforeEach(() => {
			mockQueryEngine.validateAndExecute.mockResolvedValue(execution);
		});

		it("skips chart generation for viz-only modifications", async () => {
			const result = await modifyChart(
				mockClient,
				mockQueryEngine,
				{
					sql: "SELECT id FROM orders",
					question: "orders",
					database: "test-db",
					vizModifications: { chartType: "bar" },
				},
				options,
			);

			expect(mockClient.post).not.toHaveBeenCalled();
			expect(result.chart.vegaLiteSpec).toBeUndefined();
			expect(result.modified.vizChanged).toBe(true);
		});

		it("substitutes date params without any API call when start/end params exist", async () => {
			const sql =
				"SELECT * FROM orders WHERE created_at >= {start_date:Date} AND created_at <= {end_date:Date}";

			const result = await modifyChart(
				mockClient,
				mockQueryEngine,
				{
					sql,
					question: "orders",
					database: "test-db",
					params: { start_date: "2024-01-01", end_date: "2024-01-31" },
					sqlModifications: {
						dateRange: { from: "2024-06-01", to: "2024-06-30" },
					},
				},
				options,
			);

			expect(result.sql).toBe(sql);
			expect(result.modified.sqlChanged).toBe(false);
			expect(result.params).toEqual({
				start_date: "2024-06-01",
				end_date: "2024-06-30",
			});
			expect(mockClient.post).not.toHaveBeenCalled();
		});

		it("updates the $n params Postgres binds, not only the named aliases", async () => {
			const sql = [
				"SELECT date_trunc('week', u.created_at)::date::text AS week, COUNT(*) AS signed_up_users",
				"FROM auth.users AS u",
				"WHERE u.created_at >= $1",
				"  AND u.aud = $2",
				"  AND u.created_at < $3",
				"GROUP BY week",
			].join("\n");

			const result = await modifyChart(
				mockClient,
				mockQueryEngine,
				{
					sql,
					question: "weekly signed up users",
					database: "test-db",
					params: {
						"1": "2026-09-20 00:00:00",
						"2": "authenticated",
						"3": "2026-10-20 00:00:00",
						start_date: "2026-09-20 00:00:00",
						aud: "authenticated",
						// Alias drifted from $3 on an earlier apply that missed the placeholder.
						end_date_exclusive: "2026-10-19 23:59:59",
					},
					sqlModifications: {
						dateRange: { from: "2026-10-13", to: "2026-10-19" },
					},
				},
				options,
			);

			expect(mockClient.post).not.toHaveBeenCalled();
			expect(result.params).toEqual({
				"1": "2026-10-13 00:00:00",
				"2": "authenticated",
				"3": "2026-10-19 23:59:59",
				start_date: "2026-10-13 00:00:00",
				aud: "authenticated",
				end_date_exclusive: "2026-10-19 23:59:59",
			});
		});

		it("surfaces the server's error when /v2/rewrite-datefilter returns no SQL", async () => {
			mockClient.post.mockResolvedValueOnce({ success: false, error: "no date column to filter" });

			await expect(
				modifyChart(
					mockClient,
					mockQueryEngine,
					{
						sql: "SELECT * FROM orders",
						question: "orders",
						database: "test-db",
						sqlModifications: { dateRange: { from: "2024-06-01", to: "2024-06-30" } },
					},
					options,
				),
			).rejects.toThrow("no date column to filter");
		});

		it("calls /v2/rewrite-datefilter (no /v2/query, no chart) when params are not substitutable", async () => {
			mockClient.post.mockResolvedValueOnce({
				success: true,
				sql: "SELECT * FROM orders WHERE created_at BETWEEN '2024-06-01' AND '2024-06-30'",
				params: [],
				dialect: "postgres",
				queryId: "q-rewrite",
			});

			const result = await modifyChart(
				mockClient,
				mockQueryEngine,
				{
					sql: "SELECT * FROM orders WHERE created_at BETWEEN '2024-01-01' AND '2024-01-31'",
					question: "orders",
					database: "test-db",
					params: { tenant: "t1" },
					sqlModifications: {
						dateRange: { from: "2024-06-01", to: "2024-06-30" },
					},
				},
				options,
			);

			expect(mockClient.post).toHaveBeenCalledTimes(1);
			expect(mockClient.post).toHaveBeenCalledWith(
				"/v2/rewrite-datefilter",
				expect.objectContaining({
					question: "orders",
					previous_params: [{ name: "tenant", value: "t1" }],
					date_range: { from: "2024-06-01", to: "2024-06-30" },
				}),
				"tenant-1",
				undefined,
				undefined,
				undefined,
				expect.any(String),
			);
			expect(result.queryId).toBe("q-rewrite");
			expect(result.modified.sqlChanged).toBe(true);
			expect(result.chart.vegaLiteSpec).toBeUndefined();
		});

		it("still regenerates the chart when SQL shape changes", async () => {
			mockClient.post
				.mockResolvedValueOnce({
					success: true,
					sql: "SELECT id FROM orders GROUP BY 1",
					params: [],
					dialect: "postgres",
				})
				.mockResolvedValueOnce({ chart: { mark: "bar" }, notes: null });

			await modifyChart(
				mockClient,
				mockQueryEngine,
				{
					sql: "SELECT id FROM orders",
					question: "orders",
					database: "test-db",
					sqlModifications: { timeGranularity: "month" },
				},
				options,
			);

			expect(mockClient.post).toHaveBeenCalledWith(
				"/v2/query",
				expect.anything(),
				"tenant-1",
				undefined,
				undefined,
				undefined,
				expect.any(String),
			);
			expect(mockClient.post).toHaveBeenCalledWith(
				"/chart",
				expect.anything(),
				"tenant-1",
				undefined,
				undefined,
				undefined,
				expect.any(String),
			);
		});
	});
});
