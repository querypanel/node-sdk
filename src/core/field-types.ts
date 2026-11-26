import { unwrapTypeModifiers } from "../utils/clickhouse";

/** Dialect-neutral column type, derived from the driver's type info. */
export type SqlFieldType =
	| "integer"
	| "number"
	| "string"
	| "boolean"
	| "date"
	| "timestamp"
	| "json";

export interface SqlFieldTypeInfo {
	name: string;
	type: SqlFieldType;
	/**
	 * Set by `toExactNumbers` when some values of this integer/number column do not fit a
	 * JavaScript number exactly (beyond 2^53, or more than 15 significant digits) and are
	 * returned as decimal strings instead.
	 */
	exactAsString?: true;
}

const PG_INTEGER = new Set([20, 21, 23, 26]); // int8, int2, int4, oid
const PG_NUMBER = new Set([700, 701, 1700]); // float4, float8, numeric
const PG_JSON = new Set([
	114, 3802, // json, jsonb
	// arrays: json[], bool[], int2[], int4[], text[], varchar[], int8[], float4[], float8[],
	// timestamp[], date[], timestamptz[], numeric[], uuid[], jsonb[]
	199, 1000, 1005, 1007, 1009, 1015, 1016, 1021, 1022, 1115, 1182, 1185, 1231, 2951, 3807,
]);

/** Map a Postgres (or Redshift) type OID, as `pg` reports it in `field.dataTypeID`. */
export function postgresFieldType(oid: number): SqlFieldType {
	if (PG_INTEGER.has(oid)) return "integer";
	if (PG_NUMBER.has(oid)) return "number";
	if (oid === 16) return "boolean";
	if (oid === 1082) return "date";
	if (oid === 1114 || oid === 1184) return "timestamp";
	if (PG_JSON.has(oid)) return "json";
	return "string";
}

/** Map a ClickHouse type name from the JSON format's `meta`, e.g. `Nullable(UInt64)`. */
export function clickHouseFieldType(type: string): SqlFieldType {
	const base = unwrapTypeModifiers(type);
	if (/^U?Int\d+$/i.test(base)) return "integer";
	if (/^(Float\d+|Decimal)/i.test(base)) return "number";
	if (/^Bool/i.test(base)) return "boolean";
	if (/^Date(32)?$/i.test(base)) return "date";
	if (/^DateTime/i.test(base)) return "timestamp";
	if (/^(Array|Map|Tuple|Nested|JSON|Object)\b/i.test(base)) return "json";
	return "string";
}

/** Map a BigQuery schema field type (legacy or standard SQL name) and mode. */
export function bigQueryFieldType(type: string, mode?: string): SqlFieldType {
	if (mode?.toUpperCase() === "REPEATED") return "json";
	switch (type.toUpperCase()) {
		case "INT64":
		case "INTEGER":
			return "integer";
		case "FLOAT64":
		case "FLOAT":
		case "NUMERIC":
		case "BIGNUMERIC":
			return "number";
		case "BOOL":
		case "BOOLEAN":
			return "boolean";
		case "DATE":
			return "date";
		case "DATETIME":
		case "TIMESTAMP":
			return "timestamp";
		case "RECORD":
		case "STRUCT":
		case "JSON":
			return "json";
		default:
			return "string";
	}
}

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const INTEGER_TEXT = /^[+-]?\d+$/;
const DECIMAL_TEXT = /^[+-]?(\d+\.?\d*|\.\d+)$/;

/** A double holds any decimal with at most 15 significant digits exactly. */
function decimalFitsNumber(text: string): boolean {
	const digits = text.replace(/^[+-]/, "").replace(".", "").replace(/^0+/, "");
	const significant = digits.replace(/0+$/, "");
	return significant.length <= 15;
}

/** Returns the number, or undefined when the value must stay a string to remain exact. */
function exactNumber(value: string | bigint, type: "integer" | "number"): number | undefined {
	if (typeof value === "bigint") {
		const abs = value < 0n ? -value : value;
		return abs <= MAX_SAFE ? Number(value) : undefined;
	}
	const text = value.trim();
	if (INTEGER_TEXT.test(text)) {
		const n = BigInt(text);
		return (n < 0n ? -n : n) <= MAX_SAFE ? Number(n) : undefined;
	}
	if (type === "number" && DECIMAL_TEXT.test(text) && decimalFitsNumber(text)) {
		return Number(text);
	}
	return undefined;
}

/**
 * Turn integer and numeric values that drivers return as strings or bigints (Postgres int8 and
 * numeric, ClickHouse 64-bit integers, BigQuery INT64/NUMERIC) into JavaScript numbers when that
 * loses nothing. Values that would lose precision stay exact strings and their field is marked
 * `exactAsString`. Other fields and values are returned unchanged.
 */
export function toExactNumbers(
	rows: Array<Record<string, unknown>>,
	fieldTypes: SqlFieldTypeInfo[],
): { rows: Array<Record<string, unknown>>; fieldTypes: SqlFieldTypeInfo[] } {
	const numeric = fieldTypes.filter(
		(f): f is SqlFieldTypeInfo & { type: "integer" | "number" } =>
			f.type === "integer" || f.type === "number",
	);
	if (numeric.length === 0) return { rows, fieldTypes };

	const inexact = new Set<string>();
	const outRows = rows.map((row) => {
		let out: Record<string, unknown> | undefined;
		for (const field of numeric) {
			const value = row[field.name];
			if (typeof value !== "string" && typeof value !== "bigint") continue;
			const n = exactNumber(value, field.type);
			out ??= { ...row };
			if (n === undefined) {
				if (typeof value === "bigint") out[field.name] = value.toString();
				if (typeof value === "bigint" || INTEGER_TEXT.test(value.trim()) || DECIMAL_TEXT.test(value.trim())) {
					inexact.add(field.name);
				}
			} else {
				out[field.name] = n;
			}
		}
		return out ?? row;
	});

	return {
		rows: outRows,
		fieldTypes: fieldTypes.map((f) =>
			inexact.has(f.name) ? { ...f, exactAsString: true as const } : f,
		),
	};
}
