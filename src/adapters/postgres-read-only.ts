import type { PostgresQueryResult } from "./postgres";

/**
 * Minimal client shape `queryReadOnly` needs: a `pg` `Client` or `PoolClient`
 * (one connection, so BEGIN, the query and COMMIT share a session).
 */
export interface ReadOnlyQueryClient {
	query(config: {
		text: string;
		values?: unknown[];
		queryMode?: "extended";
	}): Promise<{
		rows: Array<Record<string, unknown>>;
		fields?: Array<{ name: string; dataTypeID?: number }>;
	}>;
}

/**
 * Run one statement in a READ ONLY transaction on a single connection (QUE-101).
 *
 * - The database refuses every write, including writes inside functions.
 * - The statement is sent over the extended protocol, which accepts exactly one
 *   statement, so `SELECT 1; DROP TABLE t` (or a `SET transaction_read_only` in
 *   front of a write) cannot run.
 * - On error the transaction is rolled back so the connection is clean for reuse.
 *
 * Returns the `PostgresClientFn` result shape, so a client function is one call:
 *
 * ```ts
 * qp.attachPostgres("db", async (sql, params) => {
 *   const client = await pool.connect();
 *   try {
 *     return await queryReadOnly(client, sql, params);
 *   } finally {
 *     client.release();
 *   }
 * });
 * ```
 *
 * Works on Postgres and Redshift. Never pass a `pg.Pool` itself: each pool query may
 * use a different connection.
 */
export async function queryReadOnly(
	client: ReadOnlyQueryClient,
	sql: string,
	params?: unknown[],
): Promise<PostgresQueryResult> {
	await client.query({ text: "BEGIN READ ONLY" });
	try {
		const result = await client.query({ text: sql, values: params ?? [], queryMode: "extended" });
		await client.query({ text: "COMMIT" });
		return {
			rows: result.rows,
			// dataTypeID (the type OID) lets the adapter report fieldTypes (QUE-102).
			fields: (result.fields ?? []).map(({ name, dataTypeID }) => ({ name, dataTypeID })),
		};
	} catch (error) {
		await client.query({ text: "ROLLBACK" }).catch(() => undefined);
		throw error;
	}
}
