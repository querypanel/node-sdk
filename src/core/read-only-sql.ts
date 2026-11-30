/**
 * Statement checks for SQL QueryPanel runs on a customer database (QUE-101).
 *
 * A lexical first line of defence, not the guarantee: they refuse multiple
 * statements and statements that are not plain reads before they reach the
 * database (including the `EXPLAIN` that `validate()` runs). The guarantee is the
 * database's own read-only mode (Postgres `queryReadOnly`, ClickHouse `readonly`)
 * or a read-only database role, which also stops writes hidden inside functions.
 */
import { isPunct, type LexDialect, type Token, tokenize } from "./sql-relations";

/** A query must start with one of these words (after any opening parentheses). */
const READ_STATEMENTS: Record<LexDialect, Set<string>> = {
	postgres: new Set(["select", "with", "values", "table"]),
	clickhouse: new Set(["select", "with"]),
};

/**
 * Statements that write. Inside one read statement the only place they can run is
 * a `WITH` query body, which opens after `AS` or `[NOT] MATERIALIZED`
 * (`WITH d AS (DELETE ... RETURNING id) SELECT ...`). Elsewhere these words are
 * unreserved keywords and legal column names (`SELECT t.update, coalesce(merge, 0) ...`).
 */
const WRITABLE_CTE_STATEMENTS = new Set(["insert", "update", "delete", "merge"]);
const CTE_BODY_OPENERS = new Set(["as", "materialized"]);

/** `FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`, `FOR KEY SHARE`: row locks. */
const ROW_LOCK_WORDS = new Set(["update", "share", "no", "key"]);

/** Throws unless `sql` is a single read-only Postgres (or Redshift) statement. A trailing semicolon is allowed. */
export function assertReadOnlyPostgresSql(sql: string): void {
	const tokens = readStatementTokens(sql, "postgres");
	const write = findWrite(tokens);
	if (write) {
		throw new Error(`Only read-only SELECT queries are allowed (found ${write.toUpperCase()}).`);
	}
}

/**
 * Throws unless `sql` is a single read-only ClickHouse statement. A ClickHouse
 * SELECT cannot hold a data-modifying statement, so beyond the first word only
 * `INTO OUTFILE` and a `SETTINGS readonly = ...` override are refused. This also
 * protects client functions that do not forward `clickhouse_settings`.
 */
export function assertReadOnlyClickHouseSql(sql: string): void {
	const words = readStatementTokens(sql, "clickhouse").map(keyword);
	if (words.includes("into")) {
		throw new Error("Only read-only SELECT queries are allowed (found INTO).");
	}
	const settings = words.indexOf("settings");
	if (settings >= 0 && words.slice(settings).includes("readonly")) {
		throw new Error("Only read-only SELECT queries are allowed (found SETTINGS readonly).");
	}
}

/** Tokens of `sql`, after checking it is one statement that starts as a read. */
function readStatementTokens(sql: string, dialect: LexDialect): Token[] {
	const tokens = tokenize(sql, dialect);
	const end = tokens.findIndex((t) => isPunct(t, ";"));
	if (end >= 0 && tokens.slice(end).some((t) => !isPunct(t, ";"))) {
		throw new Error("Only one SQL statement is allowed.");
	}
	const first = tokens.find((t) => !isPunct(t, "("));
	if (!READ_STATEMENTS[dialect].has(keyword(first) ?? "")) {
		throw new Error("Only read-only SELECT queries are allowed.");
	}
	return tokens;
}

/** The construct that makes a read statement write or lock rows, if any. */
function findWrite(tokens: Token[]): string | undefined {
	for (let i = 0; i < tokens.length; i++) {
		const word = keyword(tokens[i]);
		const next = keyword(tokens[i + 1]);
		if (
			isPunct(tokens[i], "(") &&
			CTE_BODY_OPENERS.has(keyword(tokens[i - 1]) ?? "") &&
			WRITABLE_CTE_STATEMENTS.has(next ?? "")
		) {
			return next;
		}
		// INTO is reserved, so unquoted it can only be `SELECT ... INTO new_table`.
		if (word === "into") return word;
		if (word === "for" && next && ROW_LOCK_WORDS.has(next)) return `for ${next}`;
	}
	return undefined;
}

/** Lower-cased unquoted word; quoted identifiers ("update") are never keywords. */
const keyword = (t: Token | undefined) =>
	t?.kind === "word" && !t.quoted ? t.text.toLowerCase() : undefined;
