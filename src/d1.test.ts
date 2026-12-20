import { describe, expect, layer } from '@effect/vitest'
import { Context, Effect, Layer, Predicate } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import { layer as d1Layer, layerEffect as d1LayerEffect } from './d1.ts'
import type { D1DatabaseLike } from './d1.ts'
import { QueryExecutionError, QueryPreparationError, run } from './query.ts'

const sampleId = 1
const activeFlag = 1

const toEntries = (value: unknown): Map<string, unknown> =>
  Predicate.isObject(value) ? new Map(Object.entries(value)) : new Map<string, unknown>()

class WorkerBindings extends Context.Service<
  WorkerBindings,
  {
    DB: D1DatabaseLike
  }
>()('test/WorkerBindings') {}

const getUserQuery: StandardQueryV1<{ id: number }, { active: boolean; id: number }, 'sqlite'> = {
  '~standard': {
    query: {
      cardinality: 'one',
      columns: [
        { decode: Number, name: 'id' },
        { decode: (value) => value === activeFlag, name: 'active' },
      ],
      decode: (rows) => ({ active: rows[0]?.[1] === activeFlag, id: Number(rows[0]?.[0]) }),
      dialect: 'sqlite',
      encode: (input) => {
        const id = toEntries(input).get('id')
        return [Predicate.isNumber(id) ? id : 0]
      },
      output: (rows) => {
        const entries = toEntries(rows[0])
        return {
          active: entries.get('active') === true,
          id: Number(entries.get('id')),
        }
      },
      text: 'select id, active from users where id = ?',
    },
    vendor: 'reylo',
    version: 1,
  },
}

const listUsersQuery: StandardQueryV1<Record<string, never>, { id: number }[], 'sqlite'> = {
  '~standard': {
    query: {
      cardinality: 'many',
      columns: [{ decode: Number, name: 'id' }],
      decode: (rows) => rows.map((row) => ({ id: Number(row[0]) })),
      dialect: 'sqlite',
      encode: () => [],
      output: (rows) => rows.map((row) => ({ id: Number(toEntries(row).get('id')) })),
      text: 'select id from users',
    },
    vendor: 'reylo',
    version: 1,
  },
}

const postgresQuery: StandardQueryV1<Record<string, never>, number[], 'postgres'> = {
  '~standard': {
    query: {
      cardinality: 'many',
      columns: [{ decode: Number, name: 'id' }],
      decode: (rows) => rows.map((row) => Number(row[0])),
      dialect: 'postgres',
      encode: () => [],
      output: (rows) => rows.map((row) => Number(toEntries(row).get('id'))),
      text: 'select id from users',
    },
    vendor: 'reylo',
    version: 1,
  },
}

describe('d1 adapter', () => {
  const calls: { sql: string; values: unknown[] }[] = []
  const fakeD1: D1DatabaseLike = {
    prepare: (sql) => ({
      all: async () => {
        await Promise.resolve()
        calls.push({ sql, values: [] })
        return { results: [{ id: sampleId }] }
      },
      bind: (...values) => ({
        all: async () => {
          await Promise.resolve()
          calls.push({ sql, values })
          return { results: [{ active: activeFlag, id: values[0] }] }
        },
      }),
    }),
  }

  layer(d1Layer(fakeD1))((it) => {
    it.effect('executes parameterized and parameterless SQLite queries via D1', () =>
      Effect.gen(function* () {
        const user = yield* run(getUserQuery, { id: sampleId })
        const users = yield* run(listUsersQuery)
        expect(user).toStrictEqual({ active: true, id: sampleId })
        expect(users).toStrictEqual([{ id: sampleId }])
        expect(calls).toStrictEqual([
          { sql: 'select id, active from users where id = ?', values: [sampleId] },
          { sql: 'select id from users', values: [] },
        ])
      }),
    )

    it.effect('rejects non-sqlite queries before calling D1 prepare', () =>
      Effect.gen(function* () {
        const countBefore = calls.length
        const error = yield* run(postgresQuery).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryPreparationError)
        expect(calls).toHaveLength(countBefore)
      }),
    )
  })

  const bindingsLayer = Layer.succeed(WorkerBindings, { DB: fakeD1 })
  const alchemyLayer = d1LayerEffect(Effect.map(WorkerBindings, (env) => env.DB)).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes WorkerBindings into d1LayerEffect.
    Layer.provideMerge(bindingsLayer),
  )

  layer(alchemyLayer)((it) => {
    it.effect('resolves D1 binding from an Effect service via layerEffect', () =>
      Effect.gen(function* () {
        const user = yield* run(getUserQuery, { id: sampleId })
        expect(user).toStrictEqual({ active: true, id: sampleId })
      }),
    )
  })

  const failureCause = new QueryExecutionError({ cause: 'D1_ERROR: database is locked' })
  const failingD1: D1DatabaseLike = {
    prepare: () => ({
      all: async () => {
        await Promise.resolve()
        throw failureCause
      },
      bind: () => ({
        all: async () => {
          await Promise.resolve()
          throw failureCause
        },
      }),
    }),
  }

  layer(d1Layer(failingD1))((it) => {
    it.effect('wraps D1 rejections in QueryExecutionError with original cause', () =>
      Effect.gen(function* () {
        const error = yield* run(getUserQuery, { id: sampleId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe(failureCause)
      }),
    )
  })
})
