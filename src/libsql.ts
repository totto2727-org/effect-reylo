import { Effect, Layer, Predicate } from 'effect'
import type { Context } from 'effect'

import { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'

// oxlint-disable-next-line unicorn/no-null -- SQLite and @libsql/client represent SQL NULL as null.
export type LibsqlArg = null | string | number | bigint | boolean | ArrayBuffer | Uint8Array

export interface LibsqlClientLike {
  execute: (statement: { args: LibsqlArg[]; sql: string }) => PromiseLike<{ rows: unknown[] }>
}

const toLibsqlArg = (value: unknown): Effect.Effect<LibsqlArg, QueryExecutionError> => {
  if (Predicate.isNullish(value)) {
    // oxlint-disable-next-line unicorn/no-null -- SQLite and @libsql/client represent SQL NULL as null.
    return Effect.succeed(null)
  }
  if (
    Predicate.isString(value) ||
    Predicate.isNumber(value) ||
    Predicate.isBigInt(value) ||
    Predicate.isBoolean(value) ||
    value instanceof ArrayBuffer ||
    value instanceof Uint8Array
  ) {
    return Effect.succeed(value)
  }
  return Effect.fail(new QueryExecutionError({ cause: `Unsupported libSQL parameter value: ${typeof value}.` }))
}

export const make = (client: LibsqlClientLike): Context.Service.Shape<typeof QueryExecutor> => ({
  dialect: 'sqlite',
  execute: (statement: SqlStatement) =>
    Effect.forEach(statement.values, toLibsqlArg).pipe(
      Effect.flatMap((args) =>
        Effect.tryPromise({
          catch: (cause) => new QueryExecutionError({ cause }),
          try: async () => {
            const result = await client.execute({ args, sql: statement.text })
            return result.rows
          },
        }),
      ),
    ),
})

export const layer = (client: LibsqlClientLike): Layer.Layer<QueryExecutor> =>
  Layer.succeed(QueryExecutor, make(client))

export const layerEffect = <E, R>(client: Effect.Effect<LibsqlClientLike, E, R>): Layer.Layer<QueryExecutor, E, R> =>
  Layer.effect(QueryExecutor, Effect.map(client, make))
