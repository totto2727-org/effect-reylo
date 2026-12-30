import { Array, Effect, Layer, Predicate } from 'effect'
import type { Context } from 'effect'

import { BatchExecutor } from './alchemy-batch-executor.ts'
import type { BatchResults, BatchRunner, BatchTuple } from './alchemy-batch-executor.ts'
import { decodeBoundRows } from './bound-query.ts'
import type { BoundQuery } from './bound-query.ts'
import { QueryDecodeError } from './query-decode-error.ts'
import { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'

export { BatchExecutor } from './alchemy-batch-executor.ts'
export type { BatchResults, BatchRunner, BatchTuple } from './alchemy-batch-executor.ts'

export interface AlchemyD1ResultLike {
  results: unknown[]
}

export interface AlchemyD1PreparedStatementLike<E = unknown, R = never> {
  all: () => Effect.Effect<AlchemyD1ResultLike, E, R>
  bind: (...values: unknown[]) => this
}

export interface AlchemyD1ClientLike<E = unknown, R = never> {
  prepare: (sql: string) => AlchemyD1PreparedStatementLike<E, R>
}

export interface AlchemyD1BatchClientLike<
  E = unknown,
  R = never,
  Statement extends AlchemyD1PreparedStatementLike<E, R> = AlchemyD1PreparedStatementLike<E, R>,
> {
  batch: (statements: Statement[]) => Effect.Effect<AlchemyD1ResultLike[], E, R>
  prepare: (sql: string) => Statement
}

const bindStatement = <E, R, Statement extends AlchemyD1PreparedStatementLike<E, R>>(
  prepare: (sql: string) => Statement,
  statement: SqlStatement,
): Statement => {
  const prepared = prepare(statement.text)
  return Array.isArrayEmpty(statement.values) ? prepared : prepared.bind(...statement.values)
}

export const make = <E, R>(
  client: AlchemyD1ClientLike<E, R>,
): Effect.Effect<Context.Service.Shape<typeof QueryExecutor>, never, R> =>
  Effect.map(Effect.context<R>(), (context) => ({
    dialect: 'sqlite',
    execute: (statement: SqlStatement) =>
      Effect.suspend(() => bindStatement((sql) => client.prepare(sql), statement).all()).pipe(
        // oxlint-disable-next-line rules/no-effect-provide -- Captures the Alchemy client's R context once at Layer/service construction.
        Effect.provideContext(context),
        Effect.map((result) => result.results),
        Effect.mapError((cause) => new QueryExecutionError({ cause })),
        Effect.catchDefect((cause) => Effect.fail(new QueryExecutionError({ cause }))),
      ),
  }))

export const layer = <E, R>(client: AlchemyD1ClientLike<E, R>): Layer.Layer<QueryExecutor, never, R> =>
  Layer.effect(QueryExecutor, make(client))

export const layerEffect = <E, ClientError, R, ClientR>(
  client: Effect.Effect<AlchemyD1ClientLike<ClientError, ClientR>, E, R>,
): Layer.Layer<QueryExecutor, E, R | ClientR> => Layer.effect(QueryExecutor, Effect.flatMap(client, make))

const decodeBatchResults = (
  queries: BoundQuery<unknown, 'sqlite'>[],
  results: AlchemyD1ResultLike[],
): Effect.Effect<unknown[], QueryDecodeError> => {
  if (results.length !== queries.length) {
    return Effect.fail(
      new QueryDecodeError({
        cause: `Expected ${queries.length} batch results, got ${results.length}.`,
      }),
    )
  }
  return Effect.forEach(queries, (query, index) => {
    const result = results[index]
    if (Predicate.isNullish(result)) {
      return Effect.fail(new QueryDecodeError({ cause: `Missing batch result at index ${index}.` }))
    }
    return decodeBoundRows(query, result.results)
  })
}

const narrowBatchResults = <Queries extends BatchTuple>(decoded: unknown[]): BatchResults<Queries> =>
  // oxlint-disable-next-line typescript-eslint/no-unsafe-type-assertion -- Each element at index i was decoded by queries[i]'s BoundQuery decoder.
  decoded as BatchResults<Queries>

export const makeBatch = <E, R, Statement extends AlchemyD1PreparedStatementLike<E, R>>(
  client: AlchemyD1BatchClientLike<E, R, Statement>,
): Effect.Effect<BatchRunner, never, R> =>
  Effect.map(
    Effect.context<R>(),
    (context): BatchRunner =>
      <Queries extends BatchTuple>(
        queries: Queries,
      ): Effect.Effect<BatchResults<Queries>, QueryExecutionError | QueryDecodeError> => {
        const list: BoundQuery<unknown, 'sqlite'>[] = [...queries]
        if (Array.isArrayEmpty(list)) {
          return Effect.succeed(narrowBatchResults<Queries>([]))
        }
        return Effect.gen(function* () {
          const prepared = yield* Effect.try({
            catch: (cause) => new QueryExecutionError({ cause }),
            try: () => list.map((statement) => bindStatement((sql) => client.prepare(sql), statement)),
          })
          const results = yield* Effect.suspend(() => client.batch(prepared)).pipe(
            // oxlint-disable-next-line rules/no-effect-provide -- Captures the Alchemy client's R context once at Layer/service construction.
            Effect.provideContext(context),
            Effect.mapError((cause) => new QueryExecutionError({ cause })),
            Effect.catchDefect((cause) => Effect.fail(new QueryExecutionError({ cause }))),
          )
          const decoded = yield* decodeBatchResults(list, results)
          return narrowBatchResults<Queries>(decoded)
        })
      },
  )

export const batchLayer = <E, R, Statement extends AlchemyD1PreparedStatementLike<E, R>>(
  client: AlchemyD1BatchClientLike<E, R, Statement>,
): Layer.Layer<BatchExecutor, never, R> =>
  Layer.effect(
    BatchExecutor,
    Effect.map(makeBatch(client), (batch) => ({ batch })),
  )

export const batchLayerEffect = <
  E,
  ClientError,
  R,
  ClientR,
  Statement extends AlchemyD1PreparedStatementLike<ClientError, ClientR>,
>(
  client: Effect.Effect<AlchemyD1BatchClientLike<ClientError, ClientR, Statement>, E, R>,
): Layer.Layer<BatchExecutor, E, R | ClientR> =>
  Layer.effect(
    BatchExecutor,
    Effect.flatMap(client, (resolved) => Effect.map(makeBatch(resolved), (batch) => ({ batch }))),
  )

export const runBatch = <Queries extends BatchTuple>(
  queries: Queries,
): Effect.Effect<BatchResults<Queries>, QueryExecutionError | QueryDecodeError, BatchExecutor> =>
  Effect.flatMap(BatchExecutor, (executor) => executor.batch(queries))

export const makeBatchRunner = Effect.map(BatchExecutor, (executor) => executor.batch)
