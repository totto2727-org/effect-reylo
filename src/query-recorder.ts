import { Context } from 'effect'
import type { Effect } from 'effect'

import type { SqlStatement } from './query-executor.ts'

export class QueryRecorder extends Context.Service<
  QueryRecorder,
  {
    clear: Effect.Effect<void>
    recorded: Effect.Effect<SqlStatement[]>
  }
>()('@totto2727/effect-reylo/testing/QueryRecorder') {}
