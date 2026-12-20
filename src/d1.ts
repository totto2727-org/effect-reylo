import { Array, Effect, Layer } from 'effect'
import type { Context } from 'effect'

import { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'

export interface D1PreparedStatementLike {
  all: () => PromiseLike<{ results: unknown[] }>
  bind: (...values: unknown[]) => {
    all: () => PromiseLike<{ results: unknown[] }>
  }
}

export interface D1DatabaseLike {
  prepare: (sql: string) => D1PreparedStatementLike
}

export const make = (db: D1DatabaseLike): Context.Service.Shape<typeof QueryExecutor> => ({
  dialect: 'sqlite',
  execute: (statement: SqlStatement) =>
    Effect.tryPromise({
      catch: (cause) => new QueryExecutionError({ cause }),
      try: async () => {
        const prepared = db.prepare(statement.text)
        const bound = Array.isArrayEmpty(statement.values) ? prepared : prepared.bind(...statement.values)
        const result = await bound.all()
        return result.results
      },
    }),
})

export const layer = (db: D1DatabaseLike): Layer.Layer<QueryExecutor> => Layer.succeed(QueryExecutor, make(db))

export const layerEffect = <E, R>(db: Effect.Effect<D1DatabaseLike, E, R>): Layer.Layer<QueryExecutor, E, R> =>
  Layer.effect(QueryExecutor, Effect.map(db, make))
