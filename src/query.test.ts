import { describe, expect, layer, test } from '@effect/vitest'
import { Data, Effect, Exit, Layer, Predicate } from 'effect'
import type { StandardQueryV1 } from 'reylo'

import {
  makeQueryRunner,
  prepare,
  QueryDecodeError,
  QueryExecutionError,
  QueryExecutor,
  QueryPreparationError,
  run,
} from './query.ts'
import type { SqlStatement } from './query.ts'
import * as EffectReylo from './query.ts'

// oxlint-disable-next-line unicorn/no-null -- SQLite and StandardQueryV1 represent NULL as null.
const sqlNull = null
const expectedOneRow = 1
const sampleUserId = 42
const secondUserId = 7
const activeFlag = 1
const inactiveFlag = 0
const invalidBooleanFlag = 99

class FixtureError extends Data.TaggedError('FixtureError')<{
  detail: string
}> {}

interface UserRow {
  active: boolean
  id: number
  name: string | null
}

const decodeUserIdColumn = (value: unknown): number => {
  if (!Predicate.isNumber(value)) {
    throw new FixtureError({ detail: 'Expected numeric id' })
  }
  return value
}

const decodeUserNameColumn = (value: unknown): string => {
  if (!Predicate.isString(value)) {
    throw new FixtureError({ detail: 'Expected string name' })
  }
  return value
}

const decodeSqliteBooleanColumn = (value: unknown): boolean => {
  if (value !== activeFlag && value !== inactiveFlag) {
    throw new FixtureError({ detail: 'Expected SQLite boolean integer' })
  }
  return value === activeFlag
}

const materializeSingleUser = (rows: Record<string, unknown>[]): UserRow => {
  if (rows.length !== expectedOneRow) {
    throw new FixtureError({ detail: `Expected 1 row, got ${rows.length}` })
  }
  const [first] = rows
  if (Predicate.isNullish(first)) {
    throw new FixtureError({ detail: 'Missing row' })
  }
  const entries = new Map(Object.entries(first))
  const id = entries.get('id')
  const name = entries.get('name')
  const active = entries.get('active')
  return {
    active: Predicate.isBoolean(active) ? active : false,
    id: Predicate.isNumber(id) ? id : 0,
    name: Predicate.isString(name) ? name : sqlNull,
  }
}

const makeGetUserQuery = (onEncode?: () => void): StandardQueryV1<{ id: number }, UserRow, 'sqlite'> => ({
  '~standard': {
    query: {
      cardinality: 'one',
      columns: [
        { decode: decodeUserIdColumn, name: 'id' },
        { decode: decodeUserNameColumn, name: 'name' },
        { decode: decodeSqliteBooleanColumn, name: 'active' },
      ],
      decode: (rows) => {
        if (rows.length !== expectedOneRow) {
          throw new FixtureError({ detail: `Expected 1 row, got ${rows.length}` })
        }
        const [first] = rows
        if (Predicate.isNullish(first)) {
          throw new FixtureError({ detail: 'Missing row' })
        }
        const [id, name, active] = first
        return {
          active: active === activeFlag,
          id: Predicate.isNumber(id) ? id : 0,
          name: Predicate.isString(name) ? name : sqlNull,
        }
      },
      dialect: 'sqlite',
      encode: (input) => {
        onEncode?.()
        if (!Predicate.isObject(input)) {
          throw new FixtureError({ detail: 'Missing required parameter: id' })
        }
        const inputEntries = new Map(Object.entries(input))
        if (!inputEntries.has('id')) {
          throw new FixtureError({ detail: 'Missing required parameter: id' })
        }
        const id = inputEntries.get('id')
        if (!Predicate.isNumber(id)) {
          throw new FixtureError({ detail: 'Parameter id must be a number' })
        }
        return [id]
      },
      output: materializeSingleUser,
      text: 'select id, name, active from users where id = ?',
    },
    vendor: 'reylo',
    version: 1,
  },
})

const makeListUsersPostgresQuery = (): StandardQueryV1<Record<string, never>, { id: number }[], 'postgres'> => ({
  '~standard': {
    query: {
      cardinality: 'many',
      columns: [{ decode: Number, name: 'id' }],
      decode: (rows) => rows.map((row) => ({ id: Number(row[0]) })),
      dialect: 'postgres',
      encode: () => [],
      output: (rows) =>
        rows.map((row) => {
          const id = new Map(Object.entries(row)).get('id')
          return { id: Predicate.isNumber(id) ? id : 0 }
        }),
      text: 'select id from users order by id',
    },
    vendor: 'reylo',
    version: 1,
  },
})

const makeRawOnlyQuery = (): StandardQueryV1<Record<string, never>, number[], 'mysql'> => ({
  '~standard': {
    query: {
      cardinality: 'many',
      decode: (rows) => rows.map((row) => Number(row[0])),
      dialect: 'mysql',
      encode: () => [],
      text: 'select id from users',
    },
    vendor: 'reylo',
    version: 1,
  },
})

const makeExecutorLayer = (
  dialect: StandardQueryV1.Dialect,
  execute: (statement: SqlStatement) => Effect.Effect<unknown[], QueryExecutionError>,
): Layer.Layer<QueryExecutor> => Layer.succeed(QueryExecutor, { dialect, execute })

describe('public exports', () => {
  test('exports the expected public API surface', () => {
    expect(Object.keys(EffectReylo).toSorted()).toStrictEqual([
      'QueryDecodeError',
      'QueryExecutionError',
      'QueryExecutor',
      'QueryPreparationError',
      'makeQueryRunner',
      'prepare',
      'run',
    ])
  })
})

describe('query preparation', () => {
  layer(Layer.empty)((it) => {
    it.effect('encodes lazily on evaluation without requiring QueryExecutor', () =>
      Effect.gen(function* () {
        const calls: string[] = []
        const query = makeGetUserQuery(() => {
          calls.push('encode')
        })

        const effect = prepare(query, { id: sampleUserId })
        expect(calls).toStrictEqual([])

        const statement = yield* effect
        expect(calls).toStrictEqual(['encode'])
        expect(statement.dialect).toBe('sqlite')
        expect(statement.text).toBe('select id, name, active from users where id = ?')
        expect(statement.values).toStrictEqual([sampleUserId])
      }),
    )

    it.effect('wraps synchronous encode failures in QueryPreparationError', () =>
      Effect.gen(function* () {
        const encodeCause = new FixtureError({ detail: 'bad input' })
        const query: StandardQueryV1<{ id: number }, UserRow, 'sqlite'> = {
          '~standard': {
            query: {
              ...makeGetUserQuery()['~standard'].query,
              encode: () => {
                throw encodeCause
              },
            },
            vendor: 'reylo',
            version: 1,
          },
        }

        const error = yield* prepare(query, { id: sampleUserId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryPreparationError)
        expect(error.cause).toBe(encodeCause)
      }),
    )
  })
})

describe('query execution across dialects', () => {
  layer(
    makeExecutorLayer('sqlite', (statement) =>
      Effect.succeed([{ active: activeFlag, id: statement.values[0], name: sqlNull }]),
    ),
  )((it) => {
    it.effect('executes and decodes object rows through StandardQueryV1 columns and output', () =>
      Effect.gen(function* () {
        const user = yield* run(makeGetUserQuery(), { id: sampleUserId })
        expect(user).toStrictEqual({ active: true, id: sampleUserId, name: sqlNull })
      }),
    )
  })

  layer(makeExecutorLayer('postgres', () => Effect.succeed([{ id: '1' }, { id: '2' }])))((it) => {
    it.effect('supports postgres object-row decoding for parameterless queries', () =>
      Effect.gen(function* () {
        const users = yield* run(makeListUsersPostgresQuery())
        expect(users).toStrictEqual([{ id: 1 }, { id: 2 }])
      }),
    )
  })

  layer(makeExecutorLayer('mysql', () => Effect.succeed([[sampleUserId], [secondUserId]])))((it) => {
    it.effect('falls back to StandardQueryV1.decode for raw tuple rows', () =>
      Effect.gen(function* () {
        const ids = yield* run(makeRawOnlyQuery())
        expect(ids).toStrictEqual([sampleUserId, secondUserId])
      }),
    )
  })
})

describe('query error handling', () => {
  const executedOnMismatch: SqlStatement[] = []
  layer(
    makeExecutorLayer('postgres', (statement) => {
      executedOnMismatch.push(statement)
      return Effect.succeed([])
    }),
  )((it) => {
    it.effect('rejects dialect mismatch before calling executor.execute', () =>
      Effect.gen(function* () {
        const error = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(Effect.flip)
        expect(executedOnMismatch).toStrictEqual([])
        expect(error).toBeInstanceOf(QueryPreparationError)
        expect(error.cause).toBe('Expected a sqlite executor, got postgres.')
      }),
    )
  })

  const executionCause = new FixtureError({ detail: 'connection reset' })
  layer(makeExecutorLayer('sqlite', () => Effect.fail(new QueryExecutionError({ cause: executionCause }))))((it) => {
    it.effect('propagates QueryExecutionError with its original cause', () =>
      Effect.gen(function* () {
        const error = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryExecutionError)
        expect(error.cause).toBe(executionCause)
      }),
    )
  })

  layer(makeExecutorLayer('sqlite', () => Effect.succeed([])))((it) => {
    it.effect('fails with QueryDecodeError on cardinality mismatch and supports catchTag', () =>
      Effect.gen(function* () {
        const error = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryDecodeError)

        const recovered = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(
          Effect.catchTag('QueryDecodeError', () => Effect.succeed('recovered')),
        )
        expect(recovered).toBe('recovered')
      }),
    )
  })

  layer(makeExecutorLayer('sqlite', () => Effect.succeed([{ active: activeFlag, id: sampleUserId }])))((it) => {
    it.effect('fails with QueryDecodeError when a selected column is missing', () =>
      Effect.gen(function* () {
        const error = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryDecodeError)
        expect(error.cause).toBe('Missing column "name" in row.')
      }),
    )
  })

  layer(
    makeExecutorLayer('sqlite', () => Effect.succeed([{ active: invalidBooleanFlag, id: sampleUserId, name: 'Ada' }])),
  )((it) => {
    it.effect('fails with QueryDecodeError when a column decoder throws', () =>
      Effect.gen(function* () {
        const error = yield* run(makeGetUserQuery(), { id: sampleUserId }).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryDecodeError)
        expect(error.cause).toBeInstanceOf(FixtureError)
      }),
    )
  })

  layer(makeExecutorLayer('mysql', () => Effect.succeed([{ id: sampleUserId }])))((it) => {
    it.effect('fails with QueryDecodeError when object rows are returned without columns/output', () =>
      Effect.gen(function* () {
        const error = yield* run(makeRawOnlyQuery()).pipe(Effect.flip)
        expect(error).toBeInstanceOf(QueryDecodeError)
        expect(error.cause).toBe('Object-row decoding requires StandardQueryV1 columns and output.')
      }),
    )
  })
})

describe('query runner capture', () => {
  layer(
    makeExecutorLayer('sqlite', (statement) =>
      Effect.succeed([{ active: inactiveFlag, id: statement.values[0], name: 'Captured' }]),
    ),
  )((it) => {
    it.effect('captures QueryExecutor at construction time and ignores later conflicting executors', () =>
      Effect.gen(function* () {
        const runCaptured = yield* makeQueryRunner
        const conflictingExecutor = QueryExecutor.of({
          dialect: 'postgres',
          execute: () => Effect.fail(new QueryExecutionError({ cause: 'should not be called' })),
        })

        const exit = yield* runCaptured(makeGetUserQuery(), { id: secondUserId }).pipe(
          // oxlint-disable-next-line rules/no-effect-provide -- Test verifies the captured runner ignores a conflicting later executor.
          Effect.provideService(QueryExecutor, conflictingExecutor),
          Effect.exit,
        )

        expect(Exit.isSuccess(exit)).toBe(true)
        if (Exit.isSuccess(exit)) {
          expect(exit.value).toStrictEqual({ active: false, id: secondUserId, name: 'Captured' })
        }
      }),
    )
  })
})
