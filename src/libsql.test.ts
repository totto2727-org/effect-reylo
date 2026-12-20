import { describe, expect, layer } from '@effect/vitest'
import { Context, Effect, Layer, Predicate } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import { layer as libsqlLayer, layerEffect as libsqlLayerEffect } from './libsql.ts'
import type { LibsqlArg, LibsqlClientLike } from './libsql.ts'
import { QueryExecutionError, QueryExecutor, run } from './query.ts'

// oxlint-disable-next-line unicorn/no-null -- SQLite and @libsql/client represent SQL NULL as null.
const sqlNull = null
const sampleId = 5

const toEntries = (value: unknown): Map<string, unknown> =>
  Predicate.isObject(value) ? new Map(Object.entries(value)) : new Map<string, unknown>()

class LibsqlService extends Context.Service<LibsqlService, LibsqlClientLike>()('test/LibsqlService') {}

const getNoteQuery: StandardQueryV1<{ id: number; tag: string | null }, { id: number; tag: string | null }, 'sqlite'> =
  {
    '~standard': {
      query: {
        cardinality: 'one',
        columns: [
          { decode: Number, name: 'id' },
          { decode: String, name: 'tag' },
        ],
        decode: (rows) => ({ id: Number(rows[0]?.[0]), tag: Predicate.isString(rows[0]?.[1]) ? rows[0][1] : sqlNull }),
        dialect: 'sqlite',
        encode: (input) => {
          const entries = toEntries(input)
          const id = entries.get('id')
          const tag = entries.get('tag')
          return [Predicate.isNumber(id) ? id : 0, Predicate.isString(tag) ? tag : sqlNull]
        },
        output: (rows) => {
          const entries = toEntries(rows[0])
          const tag = entries.get('tag')
          return {
            id: Number(entries.get('id')),
            tag: Predicate.isString(tag) ? tag : sqlNull,
          }
        },
        text: 'select id, tag from notes where id = ? and tag is ?',
      },
      vendor: 'reylo',
      version: 1,
    },
  }

describe('libsql adapter', () => {
  const executed: { args: LibsqlArg[]; sql: string }[] = []
  const fakeClient: LibsqlClientLike = {
    execute: async (statement) => {
      await Promise.resolve()
      executed.push(statement)
      return { rows: [{ id: statement.args[0], tag: statement.args[1] }] }
    },
  }

  layer(libsqlLayer(fakeClient))((it) => {
    it.effect('executes SQLite queries with bound libSQL args and decodes rows', () =>
      Effect.gen(function* () {
        const note = yield* run(getNoteQuery, { id: sampleId, tag: sqlNull })
        expect(note).toStrictEqual({ id: sampleId, tag: sqlNull })
        expect(executed).toStrictEqual([
          { args: [sampleId, sqlNull], sql: 'select id, tag from notes where id = ? and tag is ?' },
        ])
      }),
    )

    it.effect('fails with QueryExecutionError for unsupported libSQL parameter types', () =>
      Effect.gen(function* () {
        const executor = yield* QueryExecutor
        const error = yield* executor.execute({ text: 'select ?', values: [{ unsupported: true }] }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe('Unsupported libSQL parameter value: object.')
      }),
    )
  })

  const serviceLayer = Layer.succeed(LibsqlService, fakeClient)
  const composedLayer = libsqlLayerEffect(Effect.map(LibsqlService, (client) => client)).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes LibsqlService into libsqlLayerEffect.
    Layer.provideMerge(serviceLayer),
  )

  layer(composedLayer)((it) => {
    it.effect('resolves a libSQL client from an Effect service via layerEffect', () =>
      Effect.gen(function* () {
        const note = yield* run(getNoteQuery, { id: sampleId, tag: 'work' })
        expect(note).toStrictEqual({ id: sampleId, tag: 'work' })
      }),
    )
  })

  const failureCause = new QueryExecutionError({ cause: 'SQLITE_BUSY' })
  const failingClient: LibsqlClientLike = {
    execute: async () => {
      await Promise.resolve()
      throw failureCause
    },
  }

  layer(libsqlLayer(failingClient))((it) => {
    it.effect('wraps libSQL rejections in QueryExecutionError with original cause', () =>
      Effect.gen(function* () {
        const error = yield* run(getNoteQuery, { id: sampleId, tag: sqlNull }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe(failureCause)
      }),
    )
  })
})
