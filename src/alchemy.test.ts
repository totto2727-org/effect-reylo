import { describe, expect, layer } from '@effect/vitest'
import { Context, Effect, Layer, Predicate } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import {
  batchLayer,
  layer as alchemyLayer,
  layerEffect as alchemyLayerEffect,
  makeBatchRunner,
  runBatch,
} from './alchemy.ts'
import type { AlchemyD1BatchClientLike, AlchemyD1PreparedStatementLike } from './alchemy.ts'
import { prepare, QueryDecodeError, QueryExecutionError, run } from './query.ts'

const sampleId = 1
const secondId = 2
const activeFlag = 1

const toEntries = (value: unknown): Map<string, unknown> =>
  Predicate.isObject(value) ? new Map(Object.entries(value)) : new Map<string, unknown>()

class AlchemyRuntime extends Context.Service<
  AlchemyRuntime,
  {
    tenant: string
  }
>()('test/AlchemyRuntime') {}

interface FakeStatement extends AlchemyD1PreparedStatementLike<string, AlchemyRuntime> {
  sql: string
  values: unknown[]
}

const getUserQuery: StandardQueryV1<{ id: number }, { active: boolean; id: number; tenant: string }, 'sqlite'> = {
  '~standard': {
    query: {
      cardinality: 'one',
      columns: [
        { decode: Number, name: 'id' },
        { decode: (value) => value === activeFlag, name: 'active' },
        { decode: String, name: 'tenant' },
      ],
      decode: (rows) => ({
        active: rows[0]?.[1] === activeFlag,
        id: Number(rows[0]?.[0]),
        tenant: String(rows[0]?.[2]),
      }),
      dialect: 'sqlite',
      encode: (input) => {
        const id = toEntries(input).get('id')
        return [Predicate.isNumber(id) ? id : 0]
      },
      output: (rows) => {
        if (rows.length !== 1) {
          throw new QueryDecodeError({ cause: `Expected 1 row, got ${rows.length}` })
        }
        const entries = toEntries(rows[0])
        return {
          active: entries.get('active') === true,
          id: Number(entries.get('id')),
          tenant: String(entries.get('tenant')),
        }
      },
      text: 'select id, active, tenant from users where id = ?',
    },
    vendor: 'reylo',
    version: 1,
  },
}

const insertAuditQuery: StandardQueryV1<{ id: number }, number, 'sqlite'> = {
  '~standard': {
    query: {
      cardinality: 'none',
      columns: [],
      decode: (rows) => rows.length,
      dialect: 'sqlite',
      encode: (input) => {
        const id = toEntries(input).get('id')
        return [Predicate.isNumber(id) ? id : 0]
      },
      output: (rows) => rows.length,
      text: 'insert into audit(user_id) values (?)',
    },
    vendor: 'reylo',
    version: 1,
  },
}

const makeFakeAlchemyClient = (
  calls: { kind: 'all' | 'batch'; statements: { sql: string; values: unknown[] }[] }[],
): AlchemyD1BatchClientLike<string, AlchemyRuntime, FakeStatement> => {
  const makeStatement = (sql: string, values: unknown[]): FakeStatement => ({
    all: () =>
      Effect.map(AlchemyRuntime, ({ tenant }) => {
        calls.push({ kind: 'all', statements: [{ sql, values }] })
        return { results: [{ active: activeFlag, id: values[0], tenant }] }
      }),
    bind: (...boundValues) => makeStatement(sql, boundValues),
    sql,
    values,
  })
  return {
    batch: (statements) =>
      Effect.map(AlchemyRuntime, ({ tenant }) => {
        calls.push({
          kind: 'batch',
          statements: statements.map((statement) => ({ sql: statement.sql, values: statement.values })),
        })
        return statements.map((statement) =>
          statement.sql.startsWith('insert')
            ? { results: [] }
            : { results: [{ active: activeFlag, id: statement.values[0], tenant }] },
        )
      }),
    prepare: (sql) => makeStatement(sql, []),
  }
}

describe('alchemy D1 adapter', () => {
  const calls: { kind: 'all' | 'batch'; statements: { sql: string; values: unknown[] }[] }[] = []
  const fakeClient = makeFakeAlchemyClient(calls)
  const runtimeLayer = Layer.succeed(AlchemyRuntime, { tenant: 'acme' })
  const combinedLayer = alchemyLayer(fakeClient).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes batchLayer and AlchemyRuntime into the Alchemy QueryExecutor layer.
    Layer.provideMerge(batchLayer(fakeClient)),
    // oxlint-disable-next-line rules/no-effect-provide -- Test provides AlchemyRuntime captured at Layer construction time.
    Layer.provideMerge(runtimeLayer),
  )

  layer(combinedLayer)((it) => {
    it.effect('executes single queries and captures client R context at Layer construction', () =>
      Effect.gen(function* () {
        const user = yield* run(getUserQuery, { id: sampleId })
        expect(user).toStrictEqual({ active: true, id: sampleId, tenant: 'acme' })
      }),
    )

    it.effect('executes atomic typed D1 batches and decodes each tuple element', () =>
      Effect.gen(function* () {
        const first = yield* prepare(insertAuditQuery, { id: secondId })
        const second = yield* prepare(getUserQuery, { id: secondId })
        const [inserted, loaded] = yield* runBatch([first, second])
        expect(inserted).toBe(0)
        expect(loaded).toStrictEqual({ active: true, id: secondId, tenant: 'acme' })
      }),
    )

    it.effect('supports makeBatchRunner and empty batches without calling client.batch', () =>
      Effect.gen(function* () {
        const batch = yield* makeBatchRunner
        const countBefore = calls.length
        const empty = yield* batch([])
        expect(empty).toStrictEqual([])
        expect(calls).toHaveLength(countBefore)
      }),
    )
  })

  const effectClientLayer = alchemyLayerEffect(Effect.succeed(fakeClient)).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test provides AlchemyRuntime for layerEffect.
    Layer.provideMerge(runtimeLayer),
  )

  layer(effectClientLayer)((it) => {
    it.effect('supports layerEffect for resolving Alchemy clients from Effects', () =>
      Effect.gen(function* () {
        const user = yield* run(getUserQuery, { id: sampleId })
        expect(user).toStrictEqual({ active: true, id: sampleId, tenant: 'acme' })
      }),
    )
  })
})

describe('alchemy D1 error handling', () => {
  const defectClient: AlchemyD1BatchClientLike<never> = {
    batch: () => Effect.die('D1 batch defect'),
    prepare: () => ({
      all: () => Effect.die('D1 all defect'),
      bind() {
        return this
      },
    }),
  }

  const defectLayer = alchemyLayer(defectClient).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes defect batchLayer for error handling verification.
    Layer.provideMerge(batchLayer(defectClient)),
  )

  layer(defectLayer)((it) => {
    it.effect('maps Alchemy Effect defects to QueryExecutionError for run and batch', () =>
      Effect.gen(function* () {
        const runError = yield* run(getUserQuery, { id: sampleId }).pipe(Effect.flip)
        const bound = yield* prepare(getUserQuery, { id: sampleId })
        const batchError = yield* runBatch([bound]).pipe(Effect.flip)
        expect(runError).toBeInstanceOf(QueryExecutionError)
        expect(runError.cause).toBe('D1 all defect')
        expect(batchError).toBeInstanceOf(QueryExecutionError)
        expect(batchError.cause).toBe('D1 batch defect')
      }),
    )
  })

  const shortBatchClient: AlchemyD1BatchClientLike<never> = {
    batch: () => Effect.succeed([]),
    prepare: () => ({
      all: () => Effect.succeed({ results: [] }),
      bind() {
        return this
      },
    }),
  }

  layer(batchLayer(shortBatchClient))((it) => {
    it.effect('fails with QueryDecodeError when batch returns a mismatched number of results', () =>
      Effect.gen(function* () {
        const bound = yield* prepare(getUserQuery, { id: sampleId })
        const error = yield* runBatch([bound]).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryDecodeError)
        expect(error.cause).toBe('Expected 1 batch results, got 0.')
      }),
    )
  })
})
