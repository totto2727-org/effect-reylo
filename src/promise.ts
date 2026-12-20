import { Effect } from 'effect'
import { batch as reyloBatch } from 'reylo'
import type { BatchResults, Cardinality, ClientFor, Dialect, Materialize, ParamsArg, Query } from 'reylo'

import { QueryExecutionError } from './query-execution-error.ts'

type ReyloBatchFn = typeof reyloBatch
type ReyloBatchQueries = ReyloBatchFn extends (db: never, queries: infer Queries) => unknown ? Queries : never
type ReyloBatchClient<Queries extends ReyloBatchQueries> = typeof reyloBatch<Queries> extends (
  db: infer Db,
  queries: Queries,
) => unknown
  ? Db
  : never

export const runWithClient = <Params, Row, C extends Cardinality, D extends Dialect>(
  client: ClientFor<D>,
  query: Query<Params, Row, C, D>,
  ...input: ParamsArg<NoInfer<Params>>
): Effect.Effect<Materialize<Row, C>, QueryExecutionError> =>
  Effect.tryPromise({
    catch: (cause) => new QueryExecutionError({ cause }),
    try: async () => query.run(client, ...input),
  })

export const makeClientRunner =
  <D extends Dialect>(
    client: ClientFor<D>,
  ): (<Params, Row, C extends Cardinality>(
    query: Query<Params, Row, C, D>,
    ...input: ParamsArg<NoInfer<Params>>
  ) => Effect.Effect<Materialize<Row, C>, QueryExecutionError>) =>
  <Params, Row, C extends Cardinality>(
    query: Query<Params, Row, C, D>,
    ...input: ParamsArg<NoInfer<Params>>
  ): Effect.Effect<Materialize<Row, C>, QueryExecutionError> =>
    runWithClient(client, query, ...input)

export const runBatchWithClient = <Queries extends ReyloBatchQueries>(
  client: ReyloBatchClient<Queries>,
  queries: Queries,
): Effect.Effect<BatchResults<Queries>, QueryExecutionError> =>
  Effect.tryPromise({
    catch: (cause) => new QueryExecutionError({ cause }),
    try: async () => reyloBatch(client, queries),
  })
