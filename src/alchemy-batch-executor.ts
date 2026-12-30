import { Context } from 'effect'
import type { Effect } from 'effect'

import type { BoundQuery } from './bound-query.ts'
import type { QueryDecodeError } from './query-decode-error.ts'
import type { QueryExecutionError } from './query-execution-error.ts'

export type BatchTuple = [] | [BoundQuery<unknown, 'sqlite'>, ...BoundQuery<unknown, 'sqlite'>[]]

export type BatchResults<Queries extends BatchTuple> = {
  [K in keyof Queries]: Queries[K] extends BoundQuery<infer Output, 'sqlite'> ? Output : never
}

export type BatchRunner = <Queries extends BatchTuple>(
  queries: Queries,
) => Effect.Effect<BatchResults<Queries>, QueryExecutionError | QueryDecodeError>

/** Atomic SQLite batch execution backed by an Alchemy D1 QueryDatabaseClient. */
export class BatchExecutor extends Context.Service<
  BatchExecutor,
  {
    batch: BatchRunner
  }
>()('@totto2727/effect-reylo/alchemy/BatchExecutor') {}
