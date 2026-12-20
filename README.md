# @totto2727/effect-reylo

Minimal Effect v4 query execution for upstream [Reylo](https://reylo.dev) `StandardQueryV1` queries.

## Usage

Provide a `QueryExecutor` layer from your application's database client and capture it once during service construction with `makeQueryRunner`:

```ts
import { makeQueryRunner, QueryExecutionError, QueryExecutor } from '@totto2727/effect-reylo'
import { Effect, Layer } from 'effect'

import getUser from './get_user.sql'

const makeDatabaseLayer = (db: {
  all: (sql: string, params: unknown[]) => Promise<Record<string, unknown>[]>
}): Layer.Layer<QueryExecutor> =>
  Layer.succeed(QueryExecutor, {
    dialect: 'sqlite',
    execute: (statement) =>
      Effect.tryPromise({
        try: () => db.all(statement.text, statement.values),
        catch: (cause) => new QueryExecutionError({ cause }),
      }),
  })

const makeUserService = Effect.gen(function* () {
  const runQuery = yield* makeQueryRunner
  return {
    getUser: (id: number) => runQuery(getUser, { id }),
  }
})
```

## Prerequisites and setup

Use an ESM project with Node.js 24 or newer, Effect 4, and Reylo `0.12.0` or newer:

```bash
vp add @totto2727/effect-reylo effect@^4.1.4 reylo@^0.12.0
```

## API

### `QueryExecutor` and `SqlStatement`

`QueryExecutor` is an Effect `Context.Service` (`@totto2727/effect-reylo/QueryExecutor`) providing:

- `dialect`: the executor's `StandardQueryV1.Dialect` (`'sqlite'`, `'postgres'`, `'mysql'`, etc.)
- `execute(statement: SqlStatement)`: executes `{ text, values }` and returns object rows (`Record<string, unknown>[]`) or raw tuple rows (`unknown[][]`), failing with `QueryExecutionError`

Applications retain ownership of connections, transactions, native batches, and resource lifetimes.

### `prepare(query, ...input)`

Lazily encodes a `StandardQueryV1` query into a `BoundQuery` (`{ dialect, text, values }`) without requiring `QueryExecutor` or executing database work. Useful for application-owned native batches. Fails with `QueryPreparationError` if encoding throws.

### `run(query, ...input)`

Reads `QueryExecutor` from the current Effect context, prepares the statement, verifies `executor.dialect === statement.dialect` before execution, runs `executor.execute`, and decodes object rows through `StandardQueryV1` `columns` + `output` (or tuple rows through `decode`).

### `makeQueryRunner`

An Effect requiring `QueryExecutor` that captures the executor once during service construction and returns a typed runner whose query Effects require no `QueryExecutor`.

### Tagged Errors

All errors use `Data.TaggedError` with a required `cause: unknown` field and support `Effect.catchTag`:

- `QueryPreparationError`: encoding failures or executor/query dialect mismatches
- `QueryExecutionError`: database client execution failures
- `QueryDecodeError`: row shape, column decode, or cardinality failures

## Development

See [AGENTS.md](./AGENTS.md) for maintenance instructions.

## License

MIT
