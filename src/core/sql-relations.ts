/**
 * Postgres lexing for the checks the adapter runs before SQL reaches a customer
 * database: the read-only check, the table allowlist and the tenant-schema rewrite.
 *
 * A small tokenizer, not a parser: strings, comments and dollar quotes are
 * skipped, quoted identifiers are kept as words. A relation is the name after
 * FROM (at a level where a SELECT was seen, so `EXTRACT(year FROM d)` does not
 * count) or JOIN, plus the comma-separated items of a FROM list. CTE names,
 * subqueries and table functions are not relations.
 */

export type Token =
	| { kind: "word"; text: string; quoted: boolean; start: number; end: number }
	| { kind: "punct"; text: string; start: number; end: number };

export interface Relation {
	/** Name parts as written: `[table]`, `[schema, table]` or `[database, schema, table]`. */
	parts: string[];
}

export class SqlLexError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "SqlLexError";
	}
}

export type LexDialect = "postgres" | "clickhouse";

/**
 * Tokens of `sql` as the server reads it.
 *
 * Postgres: whether a backslash escapes a quote in '...' depends on the server's
 * standard_conforming_strings, so SQL that lexes differently the two ways is refused:
 * a string could otherwise hide a table, or a second statement, from every check
 * built on these tokens.
 * ClickHouse: a backslash always escapes, `...` is a quoted identifier and # starts a comment.
 */
export function tokenize(sql: string, dialect: LexDialect = "postgres"): Token[] {
	if (dialect === "clickhouse") return lex(sql, true, true);
	const tokens = lex(sql, false);
	const other = lex(sql, true);
	if (other.length !== tokens.length || other.some((t, k) => t.start !== tokens[k]?.start || t.end !== tokens[k]?.end)) {
		throw new SqlLexError("SQL with a backslash before a quote in a string is ambiguous; use E'...' or '' to escape quotes.");
	}
	return tokens;
}

const WORD_START = /[A-Za-z_\u0080-\uffff]/;
const WORD_PART = /[A-Za-z0-9_$\u0080-\uffff]/;

function lex(sql: string, backslashEscapes: boolean, clickhouse = false): Token[] {
	const tokens: Token[] = [];
	const n = sql.length;
	const unterminated = (what: string): never => {
		throw new SqlLexError(`SQL has an unterminated ${what}.`);
	};
	/** Index after the '...' string whose opening quote is at `open`. */
	const skipString = (open: number, escapes: boolean): number => {
		let j = open + 1;
		while (j < n) {
			if (escapes && sql[j] === "\\") j += 2;
			else if (sql[j] === "'" && sql[j + 1] === "'") j += 2;
			else if (sql[j] === "'") return j + 1;
			else j++;
		}
		return unterminated("string");
	};

	let i = 0;
	while (i < n) {
		const ch = sql[i] as string;
		const next = sql[i + 1];
		if (/\s/.test(ch)) {
			i++;
		} else if ((ch === "-" && next === "-") || (clickhouse && ch === "#")) {
			while (i < n && sql[i] !== "\n") i++;
		} else if (ch === "/" && next === "*") {
			// Block comments nest in Postgres.
			let depth = 1;
			i += 2;
			while (i < n && depth > 0) {
				const pair = sql.slice(i, i + 2);
				if (pair === "/*" || pair === "*/") {
					depth += pair === "/*" ? 1 : -1;
					i += 2;
				} else i++;
			}
			if (depth > 0) unterminated("comment");
		} else if (ch === "'") {
			i = skipString(i, backslashEscapes);
		} else if (ch === "$" && /[A-Za-z_$]/.test(next ?? "")) {
			const tag = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i))?.[0];
			if (tag) {
				const end = sql.indexOf(tag, i + tag.length);
				if (end < 0) unterminated("dollar-quoted string");
				i = end + tag.length;
			} else {
				i++;
			}
		} else if (ch === '"' || (clickhouse && ch === "`")) {
			const start = i;
			let text = "";
			i++;
			while (i < n) {
				if (clickhouse && sql[i] === "\\") {
					text += sql[i + 1] ?? "";
					i += 2;
				} else if (sql[i] === ch && sql[i + 1] === ch) {
					text += ch;
					i += 2;
				} else if (sql[i] === ch) break;
				else text += sql[i++];
			}
			if (i >= n) unterminated("quoted identifier");
			i++;
			tokens.push({ kind: "word", text, quoted: true, start, end: i });
		} else if (WORD_START.test(ch)) {
			const start = i;
			while (i < n && WORD_PART.test(sql[i] as string)) i++;
			// E'...' always treats backslash as an escape.
			if (i - start === 1 && /[eE]/.test(ch) && sql[i] === "'") {
				i = skipString(i, true);
				continue;
			}
			tokens.push({ kind: "word", text: sql.slice(start, i), quoted: false, start, end: i });
		} else if (/[0-9]/.test(ch)) {
			while (i < n && /[0-9.eE]/.test(sql[i] as string)) i++;
		} else {
			tokens.push({ kind: "punct", text: ch, start: i, end: i + 1 });
			i++;
		}
	}
	return tokens;
}

/** Identifier value: unquoted words fold to lower case, quoted words keep their case. */
export const identifier = (t: Token | undefined) =>
	t?.kind === "word" ? (t.quoted ? t.text : t.text.toLowerCase()) : undefined;
const isKeyword = (t: Token | undefined, word: string) =>
	t?.kind === "word" && !t.quoted && t.text.toLowerCase() === word;
export const isPunct = (t: Token | undefined, p: string) => t?.kind === "punct" && t.text === p;

/** Words that end a FROM list item (so an alias is not mistaken for a table). */
const CLAUSE_WORDS = new Set([
	"where", "group", "order", "limit", "having", "union", "intersect", "except",
	"join", "inner", "left", "right", "full", "cross", "natural", "on", "using",
	"window", "qualify", "offset", "fetch", "for", "lateral", "as",
]);

/** Keywords that end a FROM clause at the same depth. */
const FROM_CLAUSE_END = new Set([
	"where", "group", "having", "order", "limit", "offset", "fetch", "union", "intersect",
	"except", "window", "qualify", "for", "returning",
]);

function cteNames(tokens: Token[]): Set<string> {
	// `name AS (` and `name (cols) AS (` inside WITH
	const names = new Set<string>();
	for (let k = 0; k + 2 < tokens.length; k++) {
		const value = identifier(tokens[k]);
		if (!value) continue;
		if (isKeyword(tokens[k + 1], "as") && isPunct(tokens[k + 2], "(")) names.add(value);
		if (isPunct(tokens[k + 1], "(")) {
			let j = k + 2;
			while (j < tokens.length && !isPunct(tokens[j], ")")) j++;
			if (isKeyword(tokens[j + 1], "as") && isPunct(tokens[j + 2], "(")) names.add(value);
		}
	}
	return names;
}

export function findRelations(sql: string): Relation[] {
	const tokens = tokenize(sql);
	const ctes = cteNames(tokens);
	const relations: Relation[] = [];

	/** Reads one FROM/JOIN item at `start`; returns the index after it (and its alias). */
	const readItem = (start: number): number => {
		let k = start;
		if (isKeyword(tokens[k], "lateral")) k++;
		const first = identifier(tokens[k]);
		if (!first) return k; // subquery `(`: its own SELECT is scanned in turn
		const parts = [first];
		k++;
		while (isPunct(tokens[k], ".") && identifier(tokens[k + 1])) {
			parts.push(identifier(tokens[k + 1]) as string);
			k += 2;
		}
		if (isPunct(tokens[k], "(")) return k; // table function, e.g. generate_series(...)
		if (!(parts.length === 1 && ctes.has(first))) relations.push({ parts });
		if (isKeyword(tokens[k], "as")) k++;
		const alias = tokens[k];
		if (alias?.kind === "word" && (alias.quoted || !CLAUSE_WORDS.has(alias.text.toLowerCase()))) k++;
		return k;
	};

	// Per parenthesis depth: whether a SELECT was seen, and whether we are inside its FROM
	// clause (where every top-level comma, even after a JOIN ... ON condition, starts an item).
	const selectAtDepth: boolean[] = [false];
	const inFromAtDepth: boolean[] = [false];
	const top = () => selectAtDepth.length - 1;
	for (let k = 0; k < tokens.length; k++) {
		const token = tokens[k];
		if (isPunct(token, "(")) {
			selectAtDepth.push(false);
			inFromAtDepth.push(false);
		} else if (isPunct(token, ")")) {
			if (selectAtDepth.length > 1) {
				selectAtDepth.pop();
				inFromAtDepth.pop();
			}
		} else if (isKeyword(token, "select")) {
			selectAtDepth[top()] = true;
			inFromAtDepth[top()] = false;
		} else if (isKeyword(token, "join")) {
			k = readItem(k + 1) - 1;
		} else if (
			isKeyword(token, "from") &&
			selectAtDepth[top()] &&
			!isKeyword(tokens[k - 1], "distinct") // IS [NOT] DISTINCT FROM
		) {
			inFromAtDepth[top()] = true;
			k = readItem(k + 1) - 1;
		} else if (isPunct(token, ",") && inFromAtDepth[top()]) {
			k = readItem(k + 1) - 1;
		} else if (token?.kind === "word" && !token.quoted && FROM_CLAUSE_END.has(token.text.toLowerCase())) {
			inFromAtDepth[top()] = false;
		}
	}
	return relations;
}
