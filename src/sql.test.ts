import { describe, expect, layer } from '@effect/vitest'
import { Effect, Layer, Predicate, Stream } from 'effect'
import { Reactivity } from 'effect/reactivity'
import { SqlClient, SqlError, Statement } from 'effect/sql'
import type { SqlConnection } from 'effect/sql'
import type { StandardQueryV1 } from 'reylo'

import { QueryExecutionError, run } from './query.ts'
import { layer as sqlLayer } from './sql.ts'

const sampleId = 9

const toEntries = (value: unknown): Map<string, unknown> =>
  Predicate.isObject(value) ? new Map(Object.entries(value)) : new Map<string, unknown>()

const postgresUserQuery: StandardQueryV1<{ id: number }, { id: number; user_name: string }, 'postgres'> = {
  '~standard': {
    query: {
      cardinality: 'one',
      columns: [
        { decode: Number, name: 'id' },
        { decode: String, name: 'user_name' },
      ],
      decode: (rows) => ({ id: Number(rows[0]?.[0]), user_name: String(rows[0]?.[1]) }),
      dialect: 'postgres',
      encode: (input) => {
        const id = toEntries(input).get('id')
        return [String(Predicate.isNumber(id) ? id : 0)]
      },
      output: (rows) => {
        const entries = toEntries(rows[0])
        return {
          id: Number(entries.get('id')),
          user_name: String(entries.get('user_name')),
        }
      },
      text: 'select id, user_name from users where id = $1',
    },
    vendor: 'reylo',
    version: 1,
  },
}

const makeSqlClientLayer = (
  execute: (sql: string, params: unknown[]) => Effect.Effect<Record<string, unknown>[], SqlError.SqlError>,
): Layer.Layer<SqlClient.SqlClient> => {
  const connection: SqlConnection.Connection = {
    execute: (sql, params, transformRows) =>
      execute(sql, [...params]).pipe(Effect.map((rows) => (transformRows ? transformRows(rows) : rows))),
    executeRaw: (sql, params) => execute(sql, [...params]),
    executeStream: () => Stream.empty,
    executeUnprepared: (sql, params, transformRows) =>
      execute(sql, [...params]).pipe(Effect.map((rows) => (transformRows ? transformRows(rows) : rows))),
    executeValues: () => Effect.succeed([]),
    executeValuesUnprepared: () => Effect.succeed([]),
  }
  const compiler = Statement.makeCompiler({
    dialect: 'pg',
    onCustom: () => ['', []],
    onIdentifier: (value) => value,
    onRecordUpdate: () => ['', []],
    placeholder: (index) => `$${index}`,
  })
  return Layer.effect(
    SqlClient.SqlClient,
    SqlClient.make({
      acquirer: Effect.succeed(connection),
      compiler,
      driver: 'pg',
      spanAttributes: [],
      transformRows: (rows) =>
        rows.map(() => {
          throw new SqlError.SqlError({
            reason: new SqlError.UnknownError({
              cause: 'transformRows should be disabled by withoutTransforms()',
              message: 'transformRows should be disabled',
              operation: 'execute',
            }),
          })
        }),
    }),
  ).pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test provides Reactivity required by SqlClient.make.
    Layer.provide(Reactivity.layer),
  )
}

describe('effect sql adapter', () => {
  const received: { params: unknown[]; sql: string }[] = []
  const sqlClientLayer = makeSqlClientLayer((sql, params) => {
    received.push({ params, sql })
    return Effect.succeed([{ id: '9', user_name: 'ada' }])
  })
  const composedLayer = sqlLayer('postgres').pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes SqlClient into the Effect SQL QueryExecutor layer.
    Layer.provideMerge(sqlClientLayer),
  )

  layer(composedLayer)((it) => {
    it.effect('delegates to SqlClient.withoutTransforms().unsafe() and preserves raw column names', () =>
      Effect.gen(function* () {
        const user = yield* run(postgresUserQuery, { id: sampleId })
        expect(user).toStrictEqual({ id: sampleId, user_name: 'ada' })
        expect(received).toStrictEqual([{ params: ['9'], sql: 'select id, user_name from users where id = $1' }])
      }),
    )
  })

  const sqlError = new SqlError.SqlError({
    reason: new SqlError.UnknownError({ cause: 'db down', message: 'db down', operation: 'execute' }),
  })
  const failingLayer = sqlLayer('postgres').pipe(
    // oxlint-disable-next-line rules/no-effect-provide -- Test composes failing SqlClient into the Effect SQL QueryExecutor layer.
    Layer.provideMerge(makeSqlClientLayer(() => Effect.fail(sqlError))),
  )

  layer(failingLayer)((it) => {
    it.effect('maps SqlError to QueryExecutionError preserving the original SqlError as cause', () =>
      Effect.gen(function* () {
        const error = yield* run(postgresUserQuery, { id: sampleId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe(sqlError)
      }),
    )
  })
})
