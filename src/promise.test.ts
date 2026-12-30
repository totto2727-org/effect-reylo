import { describe, expect, layer } from '@effect/vitest'
import { Effect, Layer, Predicate } from 'effect'
import { defineQuery } from 'reylo'

import { makeClientRunner, runBatchWithClient, runWithClient } from './promise.ts'
import { QueryExecutionError } from './query.ts'

const sampleId = 11
const secondId = 12

const getUser = defineQuery<{ id: number }, { id: number; name: string }, 'one', 'sqlite'>({
  cardinality: 'one',
  columns: [
    ['id', 'int'],
    ['name', 'text'],
  ],
  dialect: 'sqlite',
  params: ['id'],
  sql: 'select id, name from users where id = ?',
})

interface FakeD1Statement {
  all: () => Promise<{ results: unknown[] }>
  bind: (...values: unknown[]) => FakeD1Statement
  first: () => Promise<unknown>
}

interface FakeD1BatchClient {
  batch: (statements: FakeD1Statement[]) => Promise<{ results: unknown[] }[]>
  prepare: (_sql: string) => FakeD1Statement
}

const makeFakeD1Client = (rowsById: Map<number, string>): FakeD1BatchClient => {
  const makeStatement = (values: unknown[]): FakeD1Statement => ({
    all: async () => {
      await Promise.resolve()
      const id = Number(values[0])
      const name = rowsById.get(id)
      return { results: Predicate.isNullish(name) ? [] : [{ id, name }] }
    },
    bind: (...boundValues) => makeStatement(boundValues),
    first: async () => {
      await Promise.resolve()
      const id = Number(values[0])
      const name = rowsById.get(id)
      return Predicate.isNullish(name) ? undefined : { id, name }
    },
  })
  return {
    batch: async (statements) => {
      await Promise.resolve()
      return Promise.all(statements.map(async (statement) => statement.all()))
    },
    prepare: () => makeStatement([]),
  }
}

describe('reylo native client wrapper', () => {
  layer(Layer.empty)((it) => {
    it.effect('delegates runWithClient and makeClientRunner directly to reylo query.run', () =>
      Effect.gen(function* () {
        const db = makeFakeD1Client(
          new Map([
            [sampleId, 'Ada'],
            [secondId, 'Grace'],
          ]),
        )
        const runSqlite = makeClientRunner<'sqlite'>(db)

        const first = yield* runWithClient(db, getUser, { id: sampleId })
        const second = yield* runSqlite(getUser, { id: secondId })

        expect(first).toStrictEqual({ id: sampleId, name: 'Ada' })
        expect(second).toStrictEqual({ id: secondId, name: 'Grace' })
      }),
    )

    it.effect('delegates runBatchWithClient directly to upstream reylo batch', () =>
      Effect.gen(function* () {
        const db = makeFakeD1Client(
          new Map([
            [sampleId, 'Ada'],
            [secondId, 'Grace'],
          ]),
        )
        const [first, second] = yield* runBatchWithClient(db, [
          getUser.bindParams({ id: sampleId }),
          getUser.bindParams({ id: secondId }),
        ])

        expect(first).toStrictEqual({ id: sampleId, name: 'Ada' })
        expect(second).toStrictEqual({ id: secondId, name: 'Grace' })
      }),
    )

    it.effect('wraps client rejections in QueryExecutionError with original cause', () =>
      Effect.gen(function* () {
        const failureCause = new QueryExecutionError({ cause: 'client failed' })
        const makeFailingStatement = (): FakeD1Statement => ({
          all: async () => {
            await Promise.resolve()
            throw failureCause
          },
          bind: () => makeFailingStatement(),
          first: async () => {
            await Promise.resolve()
            throw failureCause
          },
        })
        const failingDb = {
          prepare: () => makeFailingStatement(),
        }

        const error = yield* runWithClient(failingDb, getUser, { id: sampleId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe(failureCause)
      }),
    )
  })
})
