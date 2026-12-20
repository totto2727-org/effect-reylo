import { describe, expect, layer } from '@effect/vitest'
import { Context, Effect, Layer, Predicate } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import { makeQueryRunner, QueryExecutionError, run } from './query.ts'
import { layer as stubLayer, layerError, layerQueue, layerRows, QueryRecorder } from './testing.ts'

const firstId = 1
const secondId = 2

const toEntries = (value: unknown): Map<string, unknown> =>
  Predicate.isObject(value) ? new Map(Object.entries(value)) : new Map<string, unknown>()

const getUserQuery: StandardQueryV1<{ id: number }, { id: number; name: string }, 'sqlite'> = {
  '~standard': {
    query: {
      cardinality: 'one',
      columns: [
        { decode: Number, name: 'id' },
        { decode: String, name: 'name' },
      ],
      decode: (rows) => ({ id: Number(rows[0]?.[0]), name: String(rows[0]?.[1]) }),
      dialect: 'sqlite',
      encode: (input) => {
        const id = toEntries(input).get('id')
        return [Predicate.isNumber(id) ? id : 0]
      },
      output: (rows) => {
        const entries = toEntries(rows[0])
        return {
          id: Number(entries.get('id')),
          name: String(entries.get('name')),
        }
      },
      text: 'select id, name from users where id = ?',
    },
    vendor: 'reylo',
    version: 1,
  },
}

class UserRepository extends Context.Service<
  UserRepository,
  {
    getUser: (id: number) => Effect.Effect<{ id: number; name: string }, unknown>
  }
>()('test/UserRepository') {}

const UserRepositoryLayer = Layer.effect(
  UserRepository,
  Effect.gen(function* () {
    const runQuery = yield* makeQueryRunner
    return {
      getUser: (id: number) => runQuery(getUserQuery, { id }),
    }
  }),
)

describe('testing layers', () => {
  const repoTestLayer = UserRepositoryLayer.pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test overrides QueryExecutor via Layer.provideMerge without production flags.
    Layer.provideMerge(layerRows('sqlite', [{ id: firstId, name: 'Ada' }])),
  )

  layer(repoTestLayer)((it) => {
    it.effect('overrides QueryExecutor for application services and records statements', () =>
      Effect.gen(function* () {
        const repo = yield* UserRepository
        const recorder = yield* QueryRecorder
        yield* recorder.clear

        const user = yield* repo.getUser(firstId)
        const statements = yield* recorder.recorded

        expect(user).toStrictEqual({ id: firstId, name: 'Ada' })
        expect(statements).toStrictEqual([{ text: 'select id, name from users where id = ?', values: [firstId] }])
      }),
    )
  })

  layer(
    layerQueue('sqlite', [
      [{ id: firstId, name: 'First' }],
      new QueryExecutionError({ cause: 'transient error' }),
      [{ id: secondId, name: 'Second' }],
    ]),
  )((it) => {
    it.effect('replays queued responses in order and fails when exhausted', () =>
      Effect.gen(function* () {
        const first = yield* run(getUserQuery, { id: firstId })
        const secondError = yield* run(getUserQuery, { id: secondId }).pipe(Effect.flip)
        const third = yield* run(getUserQuery, { id: secondId })
        const exhaustedError = yield* run(getUserQuery, { id: secondId }).pipe(Effect.flip)

        expect(first).toStrictEqual({ id: firstId, name: 'First' })
        expect(third).toStrictEqual({ id: secondId, name: 'Second' })
        expect(secondError).toBeInstanceOf(QueryExecutionError)
        expect([secondError.cause, exhaustedError.cause]).toStrictEqual([
          'transient error',
          'Stub query queue is exhausted.',
        ])
      }),
    )
  })

  layer(layerError('sqlite', 'disk full'))((it) => {
    it.effect('fails with QueryExecutionError and still records the attempted statement', () =>
      Effect.gen(function* () {
        const recorder = yield* QueryRecorder
        const error = yield* run(getUserQuery, { id: firstId }).pipe(Effect.flip)
        const statements = yield* recorder.recorded

        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe('disk full')
        expect(statements).toStrictEqual([{ text: 'select id, name from users where id = ?', values: [firstId] }])
      }),
    )
  })

  layer(
    stubLayer({
      dialect: 'sqlite',
      execute: (statement) => Effect.succeed([{ id: statement.values[0], name: 'Dynamic' }]),
    }),
  )((it) => {
    it.effect('supports custom execute handlers with statement recording', () =>
      Effect.gen(function* () {
        const user = yield* run(getUserQuery, { id: secondId })
        expect(user).toStrictEqual({ id: secondId, name: 'Dynamic' })
      }),
    )
  })
})
