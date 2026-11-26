/**
 * Statement checks for SQL QueryPanel runs on a customer database (QUE-101).
 *
 * This is a lexical first line of defence, not the guarantee: it refuses
 * multiple statements and statements that are not plain reads before they reach
 * the database (including the `EXPLAIN` that `validate()` runs). The guarantee is
 * a read-only transaction (`queryReadOnly`) or a read-only database role, which
 * also stops writes hidden inside functions.
 */

/** A query must start with one of these words (after any opening parentheses). */
const READ_STATEMENTS = new Set(["select", "with", "values", "table"]);

/**
 * Words that make a read statement write: data-modifying CTEs, `SELECT INTO`,
 * row locks (`FOR UPDATE`), and DDL/DCL. Quoted identifiers ("update") and
 * string literals never match.
 */
const WRITE_WORDS = new Set([
	"insert",
	"update",
	"delete",
	"merge",
	"drop",
	"alter",
	"create",
	"truncate",
	"grant",
	"revoke",
	"copy",
	"into",
	"call",
]);

export class ReadOnlySqlError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "ReadOnlySqlError";
	}
}

/**
 * Throws unless `sql` is a single read-only Postgres (or Redshift) statement.
 * A trailing semicolon is allowed.
 */
export function assertReadOnlyPostgresSql(sql: string): void {
	// Whether a backslash escapes a quote in '...' depends on the server's
	// standard_conforming_strings. Read the SQL both ways and require both to pass,
	// so a string cannot hide a second statement from this check.
	for (const backslashEscapes of [false, true]) {
		const { words, statements } = scanPostgres(sql, backslashEscapes);
		if (statements > 1) {
			throw new ReadOnlySqlError("Only one SQL statement is allowed.");
		}
		const first = words[0];
		if (!first || !READ_STATEMENTS.has(first)) {
			throw new ReadOnlySqlError("Only read-only SELECT queries are allowed.");
		}
		const write = words.find((word) => WRITE_WORDS.has(word));
		if (write) {
			throw new ReadOnlySqlError(
				`Only read-only SELECT queries are allowed (found ${write.toUpperCase()}).`,
			);
		}
	}
}

/**
 * Lower-cased bare words outside strings, comments and quoted identifiers, and
 * the number of non-empty statements. Follows Postgres lexing: nested block
 * comments, E'' strings, dollar quotes, and `$` inside identifiers.
 */
function scanPostgres(
	sql: string,
	backslashEscapes: boolean,
): { words: string[]; statements: number } {
	const words: string[] = [];
	let statements = 0;
	let statementHasContent = false;
	let i = 0;
	const n = sql.length;

	const fail = (what: string): never => {
		throw new ReadOnlySqlError(`SQL has an unterminated ${what}.`);
	};
	const content = () => {
		if (!statementHasContent) {
			statementHasContent = true;
			statements++;
		}
	};
	const skipQuoted = (start: number, escapes: boolean): number => {
		let j = start + 1;
		while (j < n) {
			const c = sql[j];
			if (escapes && c === "\\") j += 2;
			else if (c === "'" && sql[j + 1] === "'") j += 2;
			else if (c === "'") return j + 1;
			else j++;
		}
		return fail("string");
	};

	while (i < n) {
		const ch = sql[i] as string;
		const next = sql[i + 1];
		if (/\s/.test(ch)) {
			i++;
		} else if (ch === "-" && next === "-") {
			while (i < n && sql[i] !== "\n") i++;
		} else if (ch === "/" && next === "*") {
			let depth = 1;
			i += 2;
			while (i < n && depth > 0) {
				if (sql[i] === "/" && sql[i + 1] === "*") {
					depth++;
					i += 2;
				} else if (sql[i] === "*" && sql[i + 1] === "/") {
					depth--;
					i += 2;
				} else i++;
			}
			if (depth > 0) fail("comment");
		} else if (ch === ";") {
			statementHasContent = false;
			i++;
		} else if (ch === "'") {
			content();
			i = skipQuoted(i, backslashEscapes);
		} else if (ch === '"') {
			content();
			let j = i + 1;
			while (j < n && !(sql[j] === '"' && sql[j + 1] !== '"')) j += sql[j] === '"' ? 2 : 1;
			if (j >= n) fail("quoted identifier");
			i = j + 1;
		} else if (ch === "$" && /[A-Za-z_$]/.test(next ?? "")) {
			content();
			const tag = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(sql.slice(i))?.[0];
			if (!tag) {
				i++;
				continue;
			}
			const end = sql.indexOf(tag, i + tag.length);
			if (end < 0) fail("dollar-quoted string");
			i = end + tag.length;
		} else if (/[A-Za-z_\u0080-￿]/.test(ch)) {
			content();
			let j = i + 1;
			while (j < n && /[A-Za-z0-9_$\u0080-￿]/.test(sql[j] as string)) j++;
			const word = sql.slice(i, j);
			// E'...' always treats backslash as an escape.
			if (/^[eE]$/.test(word) && sql[j] === "'") {
				i = skipQuoted(j, true);
				continue;
			}
			words.push(word.toLowerCase());
			i = j;
		} else {
			content();
			i++;
		}
	}
	return { words, statements };
}
