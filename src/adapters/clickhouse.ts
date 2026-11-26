import type {
	ClickHouseSettings,
	DataFormat,
	QueryParams,
} from "@clickhouse/client";
import type {
	ColumnSchema,
	IntrospectOptions,
	SchemaIntrospection,
	TableSchema,
} from "../schema/types";
import { assertReadOnlyClickHouseSql } from "../core/read-only-sql";
import { clickHouseFieldType } from "../core/field-types";
import { parseKeyExpression, unwrapTypeModifiers } from "../utils/clickhouse";
import {
	type CatalogSchema,
	type CatalogTable,
	type DatabaseAdapter,
	type DatabaseExecutionResult,
	type ListTablesOptions,
	resolveCatalogLimit,
} from "./types";

export interface ClickHouseAdapterOptions {
	/** Optional logical database name used in introspection metadata. */
	database?: string;
	/** Override the default response format used for query execution. */
	defaultFormat?: DataFormat;
	/**
	 * Optional database kind label. Defaults to "clickhouse" but allows
	 * sub-classing/custom branding if needed.
	 */
	kind?: SchemaIntrospection["db"]["kind"];
	/**
	 * Optional allow-list of table names.
	 * When specified, introspection and queries are restricted to these tables only.
	 * ClickHouse tables are not schema-qualified, so just provide table names.
	 * `*` or `<database>.*` allows every table (same as no filter).
	 */
	allowedTables?: string[];
}

export type ClickHouseQueryResult = { json: () => Promise<unknown> };

export type ClickHouseClientFn = (
	params: QueryParams,
) => Promise<
	| ClickHouseQueryResult
	| Array<Record<string, unknown>>
	| Record<string, unknown>[]
>;

/**
 * Generated SQL runs read-only (QUE-101): with readonly=1 the server refuses writes,
 * DDL and setting changes. A user whose profile already sets readonly=1 or 2 is
 * read-only, and the server refuses to change `readonly` for that user (even to 1),
 * so it is sent only when the user's own level is 0. The client function must
 * forward `clickhouse_settings` (`client.query(params)` does).
 */
const READ_ONLY_SETTINGS: ClickHouseSettings = { readonly: "1" };
const READONLY_LEVEL_SQL = "SELECT getSetting('readonly') AS readonly";

interface QueryOptions {
	params?: Record<string, unknown>;
	format?: DataFormat;
	settings?: ClickHouseSettings;
}

type TableRow = {
	name: string;
	engine: string;
	comment: string | null;
	primary_key: string | null;
};

type ColumnRow = {
	table: string;
	name: string;
	type: string;
	position: number;
	comment: string | null;
	is_in_primary_key: string | number | null;
};

/**
 * Simplified ClickHouse adapter following IngestRequest format
 * Removed: indexes, constraints, statistics
 * Kept only: tables, columns (name, type, isPrimaryKey, comment)
 */
export class ClickHouseAdapter implements DatabaseAdapter {
	private readonly databaseName: string;
	private readonly defaultFormat: QueryParams["format"];
	private readonly kind: SchemaIntrospection["db"]["kind"];
	private readonly allowedTables?: string[];
	private readOnlySettings?: Promise<ClickHouseSettings>;

	constructor(
		private readonly clientFn: ClickHouseClientFn,
		options: ClickHouseAdapterOptions = {},
	) {
		this.databaseName = options.database ?? "default";
		this.defaultFormat = options.defaultFormat ?? "JSONEachRow";
		this.kind = options.kind ?? "clickhouse";
		if (options.allowedTables) {
			this.allowedTables = normalizeTableFilter(
				options.allowedTables,
				this.databaseName,
			);
		}
	}

	async execute(
		sql: string,
		params?: Record<string, string | number | boolean | string[] | number[]>,
	): Promise<DatabaseExecutionResult> {
		assertReadOnlyClickHouseSql(sql);
		// Validate query against allowed tables if restrictions are in place
		if (this.allowedTables) {
			this.validateQueryTables(sql);
		}

		// The JSON format carries column types in `meta`; JSONEachRow has the same values, no types.
		const format = this.defaultFormat === "JSONEachRow" ? "JSON" : this.defaultFormat;
		const { rows, meta } = await this.queryWithMeta<Record<string, unknown>>(sql, {
			...(await this.generatedSqlOptions(params)),
			format,
		});
		if (meta?.length) {
			return {
				fields: meta.map((m) => m.name),
				rows,
				fieldTypes: meta.map((m) => ({ name: m.name, type: clickHouseFieldType(m.type) })),
			};
		}
		const fields = rows.length > 0 ? Object.keys(rows[0] ?? {}) : [];
		return { fields, rows };
	}

	async validate(
		sql: string,
		params?: Record<string, string | number | boolean | string[] | number[]>,
	): Promise<void> {
		assertReadOnlyClickHouseSql(sql);
		await this.query(`EXPLAIN ${sql}`, await this.generatedSqlOptions(params));
	}

	/** Options for generated SQL: its params, and the settings that make it read-only. */
	private async generatedSqlOptions(params?: QueryOptions["params"]): Promise<QueryOptions> {
		const settings = await this.readOnlySettingsForUser();
		return params ? { params, settings } : { settings };
	}

	/** Settings that make generated SQL read-only for this user; the server is asked once. */
	private readOnlySettingsForUser(): Promise<ClickHouseSettings> {
		this.readOnlySettings ??= this.query<{ readonly?: unknown }>(READONLY_LEVEL_SQL).then(
			// Anything but a positive level (including an unreadable answer) sends readonly=1.
			([row]) => (Number(row?.readonly) > 0 ? {} : READ_ONLY_SETTINGS),
			(error: unknown) => {
				this.readOnlySettings = undefined;
				throw error;
			},
		);
		return this.readOnlySettings;
	}

	getDialect() {
		return "clickhouse" as const;
	}

	/**
	 * Simplified introspection: only collect table/column metadata for IngestRequest
	 * No indexes, constraints, or statistics
	 */
	async introspect(options?: IntrospectOptions): Promise<SchemaIntrospection> {
		// Use adapter-level allowedTables if no specific tables provided in options
		const tablesToIntrospect = options?.tables
			? normalizeTableFilter(options.tables, this.databaseName)
			: this.allowedTables;
		const allowTables = tablesToIntrospect ?? [];
		const hasFilter = allowTables.length > 0;
		const queryParams: Record<string, unknown> = {
			db: this.databaseName,
		};
		if (hasFilter) {
			queryParams.tables = allowTables;
		}

		const filterClause = hasFilter ? " AND name IN {tables:Array(String)}" : "";
		const tables = await this.query<TableRow>(
			`SELECT name, engine, comment, primary_key
       FROM system.tables
       WHERE database = {db:String}${filterClause}
       ORDER BY name`,
			{ params: queryParams },
		);

		const columnFilterClause = hasFilter
			? " AND table IN {tables:Array(String)}"
			: "";
		const columns = await this.query<ColumnRow>(
			`SELECT table, name, type, position, comment, is_in_primary_key
       FROM system.columns
       WHERE database = {db:String}${columnFilterClause}
       ORDER BY table, position`,
			{ params: queryParams },
		);

		const columnsByTable = new Map<string, ColumnSchema[]>();
		for (const rawColumn of columns) {
			const list = columnsByTable.get(rawColumn.table) ?? [];
			list.push(transformColumnRow(rawColumn));
			columnsByTable.set(rawColumn.table, list);
		}

		const tableSchemas: TableSchema[] = tables.map((table) => {
			const tableColumns = columnsByTable.get(table.name) ?? [];
			const primaryKeyColumns = parseKeyExpression(table.primary_key);

			// Mark columns as primary key
			for (const column of tableColumns) {
				column.isPrimaryKey =
					column.isPrimaryKey || primaryKeyColumns.includes(column.name);
			}

			const base: TableSchema = {
				name: table.name,
				schema: this.databaseName,
				type: asTableType(table.engine),
				columns: tableColumns,
			};

			const comment = sanitize(table.comment);
			if (comment !== undefined) {
				base.comment = comment;
			}

			return base;
		});

		return {
			db: {
				kind: this.kind,
				name: this.databaseName,
			},
			tables: tableSchemas,
			introspectedAt: new Date().toISOString(),
		};
	}

	/** The adapter is bound to one database, so this returns a single row. */
	async listSchemas(): Promise<CatalogSchema[]> {
		const rows = await this.query<{ table_count: string | number }>(
			`SELECT count() AS table_count
       FROM system.tables
       WHERE database = {db:String}`,
			{ params: { db: this.databaseName } },
		);
		return [
			{
				schema: this.databaseName,
				tableCount: toNumber(rows[0]?.table_count) ?? 0,
			},
		];
	}

	/**
	 * List tables in the bound database. Reads the full catalog (not restricted
	 * by `allowedTables`). Default limit 500, max 5000.
	 */
	async listTables(options: ListTablesOptions = {}): Promise<CatalogTable[]> {
		if (options.schema && options.schema !== this.databaseName) {
			return [];
		}
		const params: Record<string, unknown> = {
			db: this.databaseName,
			limit: resolveCatalogLimit(options.limit),
		};
		const search = options.search?.trim();
		let searchClause = "";
		if (search) {
			params.search = search;
			searchClause = " AND positionCaseInsensitive(name, {search:String}) > 0";
		}
		const rows = await this.query<{ name: string; engine: string }>(
			`SELECT name, engine
       FROM system.tables
       WHERE database = {db:String}${searchClause}
       ORDER BY name
       LIMIT {limit:UInt32}`,
			{ params },
		);
		return rows.map((row) => ({
			schema: this.databaseName,
			name: row.name,
			type: asCatalogTableType(row.engine),
		}));
	}

	private validateQueryTables(sql: string): void {
		if (!this.allowedTables || this.allowedTables.length === 0) {
			return;
		}

		const allowedSet = new Set(this.allowedTables);

		// Extract potential table references from SQL
		const tablePattern =
			/\b(FROM|JOIN)\s+(?:FINAL\s+)?(?:(?:[a-zA-Z_][a-zA-Z0-9_]*)\.)?(["'`]?[a-zA-Z_][a-zA-Z0-9_]*["'`]?)/gi;
		const matches = sql.matchAll(tablePattern);

		for (const match of matches) {
			const clause = match[1]?.toUpperCase();
			const matchIndex = match.index ?? -1;
			if (
				clause === "JOIN" &&
				matchIndex >= 0 &&
				isArrayJoinClause(sql, matchIndex)
			) {
				// ClickHouse ARRAY JOIN expands array-typed columns, not tables.
				continue;
			}

			const table = match[2]?.replace(/["'`]/g, "");
			if (table) {
				if (!allowedSet.has(table)) {
					throw new Error(
						`Query references table "${table}" which is not in the allowed tables list`,
					);
				}
			}
		}
	}

	async close(): Promise<void> {
		// No-op: lifecycle of the underlying client is controlled by the caller.
	}

	private async query<T>(sql: string, options?: QueryOptions): Promise<T[]> {
		return (await this.queryWithMeta<T>(sql, options)).rows;
	}

	private async queryWithMeta<T>(
		sql: string,
		options?: QueryOptions,
	): Promise<{ rows: T[]; meta?: ClickHouseColumnMeta[] }> {
		const params: QueryParams = {
			query: sql,
		};

		const format = options?.format ?? this.defaultFormat;
		if (format !== undefined) {
			params.format = format;
		}

		if (options?.params) {
			params.query_params = options.params;
		}

		if (options?.settings) {
			params.clickhouse_settings = options.settings;
		}

		const result = await this.clientFn(params);
		return this.extractRows<T>(result);
	}

	private async extractRows<T>(
		result:
			| ClickHouseQueryResult
			| Array<Record<string, unknown>>
			| Record<string, unknown>[],
	): Promise<{ rows: T[]; meta?: ClickHouseColumnMeta[] }> {
		if (Array.isArray(result)) {
			return { rows: result as T[] };
		}

		if (
			result &&
			typeof (result as ClickHouseQueryResult).json === "function"
		) {
			const payload = await (result as ClickHouseQueryResult).json();
			return normalizePayload<T>(payload);
		}

		return { rows: [] };
	}
}

/** One column of the ClickHouse JSON format's `meta`. */
interface ClickHouseColumnMeta {
	name: string;
	type: string;
}

function normalizePayload<T>(payload: unknown): { rows: T[]; meta?: ClickHouseColumnMeta[] } {
	if (Array.isArray(payload)) {
		return { rows: payload as T[] };
	}
	if (payload && typeof payload === "object") {
		const { data, meta } = payload as { data?: unknown; meta?: unknown };
		if (Array.isArray(data)) {
			const columns = Array.isArray(meta)
				? meta.filter(
						(m): m is ClickHouseColumnMeta =>
							!!m && typeof m.name === "string" && typeof m.type === "string",
					)
				: undefined;
			return { rows: data as T[], ...(columns?.length ? { meta: columns } : {}) };
		}
	}
	return { rows: [] };
}

/**
 * Normalize to bare table names. `*` or `<database>.*` means "all tables" and
 * returns an empty list (no filter); wildcards for other databases are ignored.
 */
function normalizeTableFilter(
	tables: string[] | null | undefined,
	databaseName: string,
): string[] {
	if (!tables?.length) return [];
	const seen = new Set<string>();
	const normalized: string[] = [];
	for (const table of tables) {
		if (!table) continue;
		const trimmed = table.trim();
		if (!trimmed) continue;
		if (trimmed === "*" || trimmed === `${databaseName}.*`) return [];
		const parts = trimmed.split(".");
		const tableName = parts[parts.length - 1];
		if (tableName === "*") continue;
		if (!tableName || seen.has(tableName)) continue;
		seen.add(tableName);
		normalized.push(tableName);
	}
	return normalized;
}

function isArrayJoinClause(sql: string, joinIndex: number): boolean {
	const beforeJoin = sql.slice(0, joinIndex);
	const previousToken = beforeJoin.trim().split(/\s+/).pop()?.toUpperCase();
	return previousToken === "ARRAY";
}

function transformColumnRow(row: ColumnRow): ColumnSchema {
	const unwrappedType = unwrapTypeModifiers(row.type);

	const column: ColumnSchema = {
		name: row.name,
		type: unwrappedType,
		rawType: row.type,
		isPrimaryKey: Boolean(toNumber(row.is_in_primary_key)),
	};

	const comment = sanitize(row.comment);
	if (comment !== undefined) column.comment = comment;

	return column;
}

function asTableType(engine: unknown): TableSchema["type"] {
	if (typeof engine === "string") {
		const normalized = engine.toLowerCase();
		// ClickHouse view engines: View, MaterializedView, LiveView
		if (normalized.includes("view")) {
			return "view";
		}
	}
	return "table";
}

function asCatalogTableType(engine: unknown): CatalogTable["type"] {
	const normalized = typeof engine === "string" ? engine.toLowerCase() : "";
	if (normalized === "materializedview") return "materialized_view";
	if (normalized.includes("view")) return "view";
	return "table";
}

function sanitize(value: unknown): string | undefined {
	if (value === null || value === undefined) return undefined;
	const trimmed = String(value).trim();
	return trimmed.length ? trimmed : undefined;
}

function toNumber(value: unknown): number | undefined {
	if (value === null || value === undefined) return undefined;
	if (typeof value === "number") return value;
	const parsed = Number.parseFloat(String(value));
	return Number.isNaN(parsed) ? undefined : parsed;
}
