import { describe, expect, it } from "vitest";
import {
	bigQueryFieldType,
	clickHouseFieldType,
	postgresFieldType,
	toExactNumbers,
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

describe("toExactNumbers", () => {
	it("turns integer and numeric strings into numbers when exact", () => {
		const result = toExactNumbers(
			[{ count: "42", total: "1234.50", name: "a" }],
			[
				{ name: "count", type: "integer" },
				{ name: "total", type: "number" },
				{ name: "name", type: "string" },
			],
		);
		expect(result.rows).toEqual([{ count: 42, total: 1234.5, name: "a" }]);
		expect(result.fieldTypes).toEqual([
			{ name: "count", type: "integer" },
			{ name: "total", type: "number" },
			{ name: "name", type: "string" },
		]);
	});

	it("keeps a column with a value beyond 2^53 as strings, so it never mixes types", () => {
		const big = "9007199254740993";
		const result = toExactNumbers(
			[{ id: big }, { id: "7" }, { id: null }],
			[{ name: "id", type: "integer" }],
		);
		expect(result.rows).toEqual([{ id: big }, { id: "7" }, { id: null }]);
		expect(result.fieldTypes).toEqual([
			{ name: "id", type: "integer", exactAsString: true },
		]);
	});

	it("keeps numerics that would lose precision as strings", () => {
		const precise = "12345678901234.56789";
		const result = toExactNumbers(
			[{ amount: precise }, { amount: "-0.001" }],
			[{ name: "amount", type: "number" }],
		);
		expect(result.rows).toEqual([{ amount: precise }, { amount: "-0.001" }]);
		expect(result.fieldTypes[0]).toEqual({
			name: "amount",
			type: "number",
			exactAsString: true,
		});
	});

	it("converts bigint values the same way", () => {
		const exact = toExactNumbers([{ n: 5n }, { n: -7n }], [{ name: "n", type: "integer" }]);
		expect(exact.rows).toEqual([{ n: 5 }, { n: -7 }]);
		expect(exact.fieldTypes[0]?.exactAsString).toBeUndefined();

		const inexact = toExactNumbers(
			[{ n: 5n }, { n: 2n ** 60n }],
			[{ name: "n", type: "integer" }],
		);
		expect(inexact.rows).toEqual([{ n: "5" }, { n: String(2n ** 60n) }]);
		expect(inexact.fieldTypes[0]?.exactAsString).toBe(true);
	});

	it("turns numbers in an inexact column into strings too (BigQuery INT64 gives both)", () => {
		const result = toExactNumbers(
			[{ id: 7 }, { id: "9007199254740993" }, { id: null }],
			[{ name: "id", type: "integer" }],
		);
		expect(result.rows).toEqual([{ id: "7" }, { id: "9007199254740993" }, { id: null }]);
		expect(result.fieldTypes[0]?.exactAsString).toBe(true);
	});

	it("decides per column: one inexact column does not affect the others", () => {
		const result = toExactNumbers(
			[{ big: "9007199254740993", small: "3" }],
			[
				{ name: "big", type: "integer" },
				{ name: "small", type: "integer" },
			],
		);
		expect(result.rows).toEqual([{ big: "9007199254740993", small: 3 }]);
		expect(result.fieldTypes).toEqual([
			{ name: "big", type: "integer", exactAsString: true },
			{ name: "small", type: "integer" },
		]);
	});

	it("leaves non-numeric strings in numeric fields alone", () => {
		const result = toExactNumbers(
			[{ v: "NaN" }],
			[{ name: "v", type: "number" }],
		);
		expect(result.rows).toEqual([{ v: "NaN" }]);
	});
});
