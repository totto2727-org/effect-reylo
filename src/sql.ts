import { Effect, Layer } from 'effect'
import type { Context } from 'effect'
import { SqlClient } from 'effect/sql'
import type { StandardQueryV1 } from 'reylo'

import { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'

export const make = (
  sql: SqlClient.Base,
  dialect: StandardQueryV1.Dialect,
): Context.Service.Shape<typeof QueryExecutor> => {
  const rawSql = sql.withoutTransforms()
  return {
    dialect,
    execute: (statement: SqlStatement) =>
      rawSql.unsafe(statement.text, statement.values).pipe(
        Effect.map((rows): unknown[] => [...rows]),
        Effect.mapError((cause) => new QueryExecutionError({ cause })),
      ),
  }
}

export const layer = (dialect: StandardQueryV1.Dialect): Layer.Layer<QueryExecutor, never, SqlClient.SqlClient> =>
  Layer.effect(
    QueryExecutor,
    Effect.map(SqlClient.SqlClient, (sql) => make(sql, dialect)),
  )
