import { Array, Effect, Predicate } from 'effect'
import type { Context } from 'effect'
import type { ParamsArg, StandardQueryV1 } from 'reylo'

import { QueryDecodeError } from './query-decode-error.ts'
import type { QueryExecutionError } from './query-execution-error.ts'
import { QueryExecutor } from './query-executor.ts'
import type { SqlStatement } from './query-executor.ts'
import { QueryPreparationError } from './query-preparation-error.ts'

export { QueryDecodeError } from './query-decode-error.ts'
export { QueryExecutionError } from './query-execution-error.ts'
export { QueryExecutor, type SqlStatement } from './query-executor.ts'
export { QueryPreparationError } from './query-preparation-error.ts'

const decodeRows = Symbol('@totto2727/effect-reylo/decodeRows')

/** A lazily prepared SQL statement that retains its dialect and inferred result type. */
export interface BoundQuery<Output, D extends StandardQueryV1.Dialect = StandardQueryV1.Dialect> extends SqlStatement {
  dialect: D
  [decodeRows]: (rows: unknown[]) => Effect.Effect<Output, QueryDecodeError>
}

const decodeObjectRow = (
  columns: StandardQueryV1.Column[],
  row: unknown,
): Effect.Effect<Record<string, unknown>, QueryDecodeError> => {
  if (!Predicate.isObject(row) || Array.isArray(row)) {
    return Effect.fail(new QueryDecodeError({ cause: 'Expected every row to be an object.' }))
  }
  const rowEntries = new Map(Object.entries(row))
  return Effect.forEach(columns, (column): Effect.Effect<[string, unknown], QueryDecodeError> => {
    if (!rowEntries.has(column.name)) {
      return Effect.fail(new QueryDecodeError({ cause: `Missing column "${column.name}" in row.` }))
    }
    const rawValue = rowEntries.get(column.name)
    if (Predicate.isNullish(rawValue)) {
      // oxlint-disable-next-line unicorn/no-null -- StandardQueryV1 represents SQL NULL as null.
      return Effect.succeed([column.name, null])
    }
    return Effect.try({
      try: (): [string, unknown] => [column.name, column.decode(rawValue)],
      catch: (cause) => new QueryDecodeError({ cause }),
    })
  }).pipe(Effect.map((entries) => Object.fromEntries(entries)))
}

const decodeStandardRows = <Output>(
  standard: StandardQueryV1.Query<Output>,
  rows: unknown[],
): Effect.Effect<Output, QueryDecodeError> => {
  if (Array.isArrayEmpty(rows)) {
    return Effect.try({
      try: () => (standard.output ? standard.output([]) : standard.decode([])),
      catch: (cause) => new QueryDecodeError({ cause }),
    })
  }
  const [firstRow] = rows
  if (Array.isArray(firstRow)) {
    return Effect.forEach(rows, (row): Effect.Effect<unknown[], QueryDecodeError> => {
      if (!Array.isArray(row)) {
        return Effect.fail(new QueryDecodeError({ cause: 'Expected every row to be an array of raw values.' }))
      }
      return Effect.succeed(row)
    }).pipe(
      Effect.flatMap((rawRows) =>
        Effect.try({
          try: () => standard.decode(rawRows),
          catch: (cause) => new QueryDecodeError({ cause }),
        }),
      ),
    )
  }
  if (Predicate.isNullish(standard.columns) || !standard.output) {
    return Effect.fail(
      new QueryDecodeError({ cause: 'Object-row decoding requires StandardQueryV1 columns and output.' }),
    )
  }
  const columns = [...standard.columns]
  return Effect.forEach(rows, (row) => decodeObjectRow(columns, row)).pipe(
    Effect.flatMap((decodedRows) =>
      Effect.try({
        try: () => (standard.output ? standard.output(decodedRows) : standard.decode([])),
        catch: (cause) => new QueryDecodeError({ cause }),
      }),
    ),
  )
}

// Encodes a StandardQueryV1 statement lazily without accessing an executor or executing database work.
export const prepare = <Input, Output, D extends StandardQueryV1.Dialect>(
  query: StandardQueryV1<Input, Output, D>,
  ...input: ParamsArg<NoInfer<Input>>
): Effect.Effect<BoundQuery<Output, D>, QueryPreparationError> =>
  Effect.try({
    try: () => {
      const standard = query['~standard'].query
      const values = [...standard.encode(input[0])]
      return {
        dialect: standard.dialect,
        text: standard.text,
        values,
        [decodeRows]: (rows: unknown[]) => decodeStandardRows(standard, rows),
      }
    },
    catch: (cause) => new QueryPreparationError({ cause }),
  })

const runWithExecutor = <Input, Output, D extends StandardQueryV1.Dialect>(
  executor: Context.Service.Shape<typeof QueryExecutor>,
  query: StandardQueryV1<Input, Output, D>,
  ...input: ParamsArg<NoInfer<Input>>
): Effect.Effect<Output, QueryPreparationError | QueryExecutionError | QueryDecodeError> =>
  Effect.gen(function* () {
    const statement = yield* prepare(query, ...input)
    if (executor.dialect !== statement.dialect) {
      return yield* Effect.fail(
        new QueryPreparationError({
          cause: `Expected a ${statement.dialect} executor, got ${executor.dialect}.`,
        }),
      )
    }
    const rows = yield* executor.execute(statement)
    return yield* statement[decodeRows](rows)
  })

// Runs a StandardQueryV1 statement through the injected QueryExecutor and decodes its rows.
export const run = <Input, Output, D extends StandardQueryV1.Dialect>(
  query: StandardQueryV1<Input, Output, D>,
  ...input: ParamsArg<NoInfer<Input>>
): Effect.Effect<Output, QueryPreparationError | QueryExecutionError | QueryDecodeError, QueryExecutor> =>
  Effect.flatMap(QueryExecutor, (executor) => runWithExecutor(executor, query, ...input))

/** Captures the executor once when constructing an application service. */
export const makeQueryRunner = Effect.map(
  QueryExecutor,
  (executor) =>
    <Input, Output, D extends StandardQueryV1.Dialect>(
      query: StandardQueryV1<Input, Output, D>,
      ...input: ParamsArg<NoInfer<Input>>
    ): Effect.Effect<Output, QueryPreparationError | QueryExecutionError | QueryDecodeError> =>
      runWithExecutor(executor, query, ...input),
)
