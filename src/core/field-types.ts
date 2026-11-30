import { unwrapTypeModifiers } from "../utils/clickhouse";

/** Dialect-neutral column types, derived from the driver's type info. */
export const SQL_FIELD_TYPES = [
	"integer",
	"number",
	"string",
	"boolean",
	"date",
	"timestamp",
	"json",
] as const;

export type SqlFieldType = (typeof SQL_FIELD_TYPES)[number];

export interface SqlFieldTypeInfo {
	name: string;
	type: SqlFieldType;
	/**
	 * Set by `toExactNumbers` when a value of this integer/number column does not fit a
	 * JavaScript number exactly (beyond 2^53, or more than 15 significant digits): the whole
	 * column is then returned as decimal strings, so a column never mixes numbers and strings.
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

const INTEGER_TEXT = /^[+-]?\d+$/;
const DECIMAL_TEXT = /^[+-]?(\d+\.?\d*|\.\d+)$/;

/** A double holds any decimal with at most 15 significant digits exactly. */
function decimalFitsNumber(text: string): boolean {
	const digits = text.replace(/^[+-]/, "").replace(".", "").replace(/^0+/, "");
	return digits.replace(/0+$/, "").length <= 15;
}

/** The value as a number when that is exact; undefined when it is not numeric or would round. */
function exactNumber(value: string | bigint): number | undefined {
	const text = typeof value === "bigint" ? value.toString() : value.trim();
	if (INTEGER_TEXT.test(text)) {
		const n = Number(text);
		return Number.isSafeInteger(n) ? n : undefined;
	}
	return DECIMAL_TEXT.test(text) && decimalFitsNumber(text) ? Number(text) : undefined;
}

function isDriverNumber(value: unknown): value is string | bigint {
	return typeof value === "string" || typeof value === "bigint";
}

/**
 * Turn integer and numeric columns that drivers return as strings or bigints (Postgres int8 and
 * numeric, ClickHouse 64-bit integers, BigQuery NUMERIC) into JavaScript numbers when every value
 * of the column converts exactly. Otherwise the whole column becomes decimal strings (bigints and
 * numbers too, so it never mixes types) and its field is marked `exactAsString`. Other columns are returned unchanged.
 */
export function toExactNumbers(
	rows: Array<Record<string, unknown>>,
	fieldTypes: SqlFieldTypeInfo[],
): { rows: Array<Record<string, unknown>>; fieldTypes: SqlFieldTypeInfo[] } {
	const toNumbers: string[] = [];
	const toStrings = new Set<string>();
	for (const { name, type } of fieldTypes) {
		if (type !== "integer" && type !== "number") continue;
		const values = rows.map((row) => row[name]).filter(isDriverNumber);
		if (values.length === 0) continue;
		if (values.every((v) => exactNumber(v) !== undefined)) toNumbers.push(name);
		else toStrings.add(name);
	}
	if (toNumbers.length === 0 && toStrings.size === 0) return { rows, fieldTypes };

	return {
		rows: rows.map((row) => {
			const out = { ...row };
			for (const name of toNumbers) {
				const value = out[name];
				if (isDriverNumber(value)) out[name] = exactNumber(value);
			}
			for (const name of toStrings) {
				const value = out[name];
				if (typeof value === "bigint" || typeof value === "number") out[name] = String(value);
			}
			return out;
		}),
		fieldTypes: fieldTypes.map((f) =>
			toStrings.has(f.name) ? { ...f, exactAsString: true as const } : f,
		),
	};
}
