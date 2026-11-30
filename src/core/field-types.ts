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

/**
 * A column's type as the driver reported it. Values in the rows are the driver's own: Postgres
 * int8/numeric and ClickHouse 64-bit integers arrive as strings, for example.
 */
export interface SqlFieldTypeInfo {
	name: string;
	type: SqlFieldType;
}

const PG_INTEGER = new Set([20, 21, 23, 26]); // int8, int2, int4, oid
const PG_NUMBER = new Set([700, 701, 1700]); // float4, float8, numeric
// Types `pg` parses into a JS object or array (pg-types 2.x lib/textParsers.js): json, jsonb,
// point, circle, interval, and every array type it registers.
const PG_JSON = new Set([
	114, 3802, 600, 718, 1186,
	199, 651, 791, 1000, 1001, 1005, 1007, 1008, 1009, 1014, 1015, 1016, 1017, 1021, 1022, 1028,
	1040, 1041, 1115, 1182, 1183, 1185, 1187, 1231, 1270, 2951, 3807, 3907,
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
