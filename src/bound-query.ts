import type { Effect } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import type { QueryDecodeError } from './query-decode-error.ts'
import type { SqlStatement } from './query-executor.ts'

export const decodeRows = Symbol('@totto2727/effect-reylo/decodeRows')

/** A lazily prepared SQL statement that retains its dialect and inferred result type. */
export interface BoundQuery<Output, D extends StandardQueryV1.Dialect = StandardQueryV1.Dialect> extends SqlStatement {
  dialect: D
  [decodeRows]: (rows: unknown[]) => Effect.Effect<Output, QueryDecodeError>
}

export const decodeBoundRows = <Output, D extends StandardQueryV1.Dialect>(
  statement: BoundQuery<Output, D>,
  rows: unknown[],
): Effect.Effect<Output, QueryDecodeError> => statement[decodeRows](rows)
