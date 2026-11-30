import { describe, expect, it } from "vitest";
import {
	bigQueryFieldType,
	clickHouseFieldType,
	postgresFieldType,
} from "./field-types";

describe("postgresFieldType", () => {
	it.each([
		[20, "integer"],
		[23, "integer"],
		[1700, "number"],
		[701, "number"],
		[16, "boolean"],
		[1082, "date"],
		[1184, "timestamp"],
		[3802, "json"],
		[1007, "json"],
		[25, "string"],
		[2950, "string"],
	])("maps OID %i to %s", (oid, type) => {
		expect(postgresFieldType(oid)).toBe(type);
	});
});

describe("clickHouseFieldType", () => {
	it.each([
		["UInt64", "integer"],
		["Nullable(Int32)", "integer"],
		["LowCardinality(Nullable(String))", "string"],
		["Decimal(18, 2)", "number"],
		["Float64", "number"],
		["Bool", "boolean"],
		["Date32", "date"],
		["DateTime64(3, 'UTC')", "timestamp"],
		["Array(String)", "json"],
		["Map(String, UInt8)", "json"],
		["UUID", "string"],
	])("maps %s to %s", (chType, type) => {
		expect(clickHouseFieldType(chType)).toBe(type);
	});
});

describe("bigQueryFieldType", () => {
	it.each([
		["INT64", undefined, "integer"],
		["INTEGER", "NULLABLE", "integer"],
		["NUMERIC", undefined, "number"],
		["FLOAT64", undefined, "number"],
		["BOOL", undefined, "boolean"],
		["DATE", undefined, "date"],
		["TIMESTAMP", undefined, "timestamp"],
		["DATETIME", undefined, "timestamp"],
		["RECORD", undefined, "json"],
		["STRING", "REPEATED", "json"],
		["STRING", undefined, "string"],
	])("maps %s (%s) to %s", (bqType, mode, type) => {
		expect(bigQueryFieldType(bqType, mode)).toBe(type);
	});
});
