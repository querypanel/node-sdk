/**
 * Statement check for SQL QueryPanel runs on a customer Postgres (QUE-101).
 *
 * A lexical first line of defence, not the guarantee: it refuses multiple
 * statements and statements that are not plain reads before they reach the
 * database (including the `EXPLAIN` that `validate()` runs). The guarantee is a
 * read-only transaction (`queryReadOnly`) or a read-only database role, which also
 * stops writes hidden inside functions.
 */
import { isPunct, tokenize } from "./sql-relations";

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

/** Throws unless `sql` is a single read-only Postgres (or Redshift) statement. A trailing semicolon is allowed. */
export function assertReadOnlyPostgresSql(sql: string): void {
	const tokens = tokenize(sql);
	const end = tokens.findIndex((t) => isPunct(t, ";"));
	if (end >= 0 && tokens.slice(end).some((t) => !isPunct(t, ";"))) {
		throw new Error("Only one SQL statement is allowed.");
	}
	const words = tokens.flatMap((t) => (t.kind === "word" && !t.quoted ? [t.text.toLowerCase()] : []));
	if (!READ_STATEMENTS.has(words[0] ?? "")) {
		throw new Error("Only read-only SELECT queries are allowed.");
	}
	const write = words.find((word) => WRITE_WORDS.has(word));
	if (write) {
		throw new Error(`Only read-only SELECT queries are allowed (found ${write.toUpperCase()}).`);
	}
}
