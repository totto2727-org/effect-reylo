import { Context } from 'effect'
import type { Effect } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import type { QueryExecutionError } from './query-execution-error.ts'

/** An encoded SQL statement, independent of any database client. */
export interface SqlStatement {
  text: string
  values: unknown[]
}

/** Applications provide a layer whose executor returns object rows or raw tuple rows for its SQL dialect. */
export class QueryExecutor extends Context.Service<
  QueryExecutor,
  {
    dialect: StandardQueryV1.Dialect
    execute: (statement: SqlStatement) => Effect.Effect<unknown[], QueryExecutionError>
  }
>()('@totto2727/effect-reylo/QueryExecutor') {}
