import { Array, Effect, Layer, Predicate, Ref } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'
import { QueryRecorder } from './query-recorder.ts'

export { QueryRecorder } from './query-recorder.ts'

export interface StubExecutorOptions {
  dialect: StandardQueryV1.Dialect
  execute: (statement: SqlStatement) => Effect.Effect<unknown[], QueryExecutionError>
}

export const layer = (options: StubExecutorOptions): Layer.Layer<QueryExecutor | QueryRecorder> =>
  Layer.unwrap(
    Effect.gen(function* () {
      const statements = yield* Ref.make<SqlStatement[]>([])
      const recorderLayer = Layer.succeed(QueryRecorder, {
        clear: Ref.set(statements, []),
        recorded: Ref.get(statements).pipe(Effect.map((items) => [...items])),
      })
      const executorLayer = Layer.succeed(QueryExecutor, {
        dialect: options.dialect,
        execute: (statement) =>
          Ref.update(statements, (items) => [...items, { text: statement.text, values: [...statement.values] }]).pipe(
            Effect.andThen(options.execute(statement)),
          ),
      })
      // oxlint-disable-next-line rules/no-effect-provide -- Testing layer composes QueryExecutor and QueryRecorder into one test harness layer.
      return executorLayer.pipe(Layer.provideMerge(recorderLayer))
    }),
  )

export const layerRows = (
  dialect: StandardQueryV1.Dialect,
  rows: unknown[],
): Layer.Layer<QueryExecutor | QueryRecorder> =>
  layer({
    dialect,
    execute: () => Effect.succeed([...rows]),
  })

export const layerError = (
  dialect: StandardQueryV1.Dialect,
  cause: unknown,
): Layer.Layer<QueryExecutor | QueryRecorder> =>
  layer({
    dialect,
    execute: () => Effect.fail(new QueryExecutionError({ cause })),
  })

export const layerQueue = (
  dialect: StandardQueryV1.Dialect,
  responses: (unknown[] | QueryExecutionError)[],
): Layer.Layer<QueryExecutor | QueryRecorder> =>
  Layer.unwrap(
    Effect.gen(function* () {
      const remaining = yield* Ref.make<(unknown[] | QueryExecutionError)[]>([...responses])
      return layer({
        dialect,
        execute: () =>
          Ref.modify(
            remaining,
            (items): [unknown[] | QueryExecutionError | undefined, (unknown[] | QueryExecutionError)[]] => {
              if (Array.isArrayEmpty(items)) {
                return [undefined, []]
              }
              const [head, ...tail] = items
              return [head, tail]
            },
          ).pipe(
            Effect.flatMap((next) => {
              if (Predicate.isNullish(next)) {
                return Effect.fail(new QueryExecutionError({ cause: 'Stub query queue is exhausted.' }))
              }
              if (Array.isArray(next)) {
                return Effect.succeed([...next])
              }
              return Effect.fail(next)
            }),
          ),
      })
    }),
  )
