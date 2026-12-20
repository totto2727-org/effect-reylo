# @totto2727/effect-reylo

Minimal Effect v4 query execution for [Reylo](https://reylo.dev) `StandardQueryV1` queries.

## Usage

Install the package with its peer dependencies:

```bash
vp add @totto2727/effect-reylo effect@^4.1.4 reylo@^0.12.0
```

Define a SQL query with Reylo (`src/get_user.sql`):

```sql
select id, name, active
from users
where id = :id
```

Wrap your database client in a `QueryExecutor` layer, build a service with `makeQueryRunner`, handle tagged errors with `Effect.catchTag`, and provide the layer at your application's composition root:

```ts
import { makeQueryRunner, QueryExecutionError, QueryExecutor } from '@totto2727/effect-reylo'
import { Effect, Layer } from 'effect'

import getUser from './get_user.sql'

interface D1LikeDatabase {
  prepare: (sql: string) => {
    bind: (...values: unknown[]) => {
      all: () => Promise<{ results: Record<string, unknown>[] }>
    }
  }
}

const makeD1ExecutorLayer = (db: D1LikeDatabase): Layer.Layer<QueryExecutor> =>
  Layer.succeed(QueryExecutor, {
    dialect: 'sqlite',
    execute: (statement) =>
      Effect.tryPromise({
        try: async () => {
          const result = await db
            .prepare(statement.text)
            .bind(...statement.values)
            .all()
          return result.results
        },
        catch: (cause) => new QueryExecutionError({ cause }),
      }),
  })

const makeUserService = Effect.gen(function* () {
  const runQuery = yield* makeQueryRunner
  return {
    getUser: (id: number) => runQuery(getUser, { id }),
  }
})

const program = Effect.gen(function* () {
  const users = yield* makeUserService
  return yield* users.getUser(1).pipe(
    Effect.catchTag('QueryPreparationError', (error) =>
      Effect.fail(`Invalid query input or dialect: ${String(error.cause)}`),
    ),
    Effect.catchTag('QueryExecutionError', (error) => Effect.fail(`Database execution failed: ${String(error.cause)}`)),
    Effect.catchTag('QueryDecodeError', (error) =>
      Effect.fail(`Unexpected row shape or cardinality: ${String(error.cause)}`),
    ),
  )
})

const user = await Effect.runPromise(program.pipe(Effect.provide(makeD1ExecutorLayer(env.DB))))
// { id: 1, name: 'Ada', active: true }
```

## Prerequisites and setup

Use an ESM project with Node.js 24 or newer, `effect` `^4.1.4`, and `reylo` `^0.12.0`:

```bash
vp add @totto2727/effect-reylo effect@^4.1.4 reylo@^0.12.0
```

Configure Reylo in your project so `.sql` imports produce `StandardQueryV1` queries.

## API

### `QueryExecutor`

An Effect `Context.Service` (`@totto2727/effect-reylo/QueryExecutor`) that connects query execution to your database client. Its shape has two members:

- `dialect: StandardQueryV1.Dialect` (`'sqlite'`, `'postgres'`, `'mysql'`, or another dialect identifier)
- `execute: (statement: SqlStatement) => Effect.Effect<unknown[], QueryExecutionError>`

The executor may return either object rows (`Record<string, unknown>[]`) or raw tuple rows (`unknown[][]`). Your application owns connections, transactions, native batches, and resource lifetimes.

```ts
import { QueryExecutionError, QueryExecutor } from '@totto2727/effect-reylo'
import { Effect, Layer } from 'effect'

const SqliteExecutorLayer = Layer.succeed(QueryExecutor, {
  dialect: 'sqlite',
  execute: (statement) =>
    Effect.tryPromise({
      try: () => client.all(statement.text, statement.values),
      catch: (cause) => new QueryExecutionError({ cause }),
    }),
})
```

### `makeQueryRunner`

An Effect requiring `QueryExecutor` that captures the executor once during service construction. It returns a typed runner function whose returned Effects require no `QueryExecutor`, even if evaluated later under a different or absent `QueryExecutor` context.

```ts
import { makeQueryRunner } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import getUser from './get_user.sql'
import listUsers from './list_users.sql'

const makeUserRepository = Effect.gen(function* () {
  const runQuery = yield* makeQueryRunner
  return {
    getById: (id: number) => runQuery(getUser, { id }),
    listAll: () => runQuery(listUsers),
  }
})
```

### `run(query, ...input)`

Reads `QueryExecutor` from the current Effect context on each evaluation, prepares the query, verifies that `executor.dialect === statement.dialect` before executing, runs `executor.execute`, and decodes the returned rows through `StandardQueryV1` (`columns` + `output` for object rows, or `decode` for raw tuple rows).

```ts
import { run } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import getUser from './get_user.sql'

const loadUser = (id: number) =>
  Effect.gen(function* () {
    return yield* run(getUser, { id })
  })
```

### `prepare(query, ...input)`

Lazily encodes a `StandardQueryV1` query into a `BoundQuery` without requiring `QueryExecutor` or executing database work. Encoding runs only when the Effect is evaluated. Use `prepare` when passing encoded statements to an application-owned native batch API.

```ts
import { prepare } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import insertEvent from './insert_event.sql'
import updateCounter from './update_counter.sql'

const prepareAuditBatch = (userId: number) =>
  Effect.gen(function* () {
    const first = yield* prepare(insertEvent, { userId })
    const second = yield* prepare(updateCounter, { userId })
    return [first, second]
  })
```

### `SqlStatement`

An encoded SQL statement passed to `QueryExecutor.execute`:

```ts
import type { SqlStatement } from '@totto2727/effect-reylo'

const formatStatement = (statement: SqlStatement): string => `${statement.text} [${statement.values.length} params]`
```

Fields:

- `text: string` — SQL text with dialect positional placeholders
- `values: unknown[]` — ordered bound parameter values

### `BoundQuery<Output, D>`

Extends `SqlStatement` with `dialect: D` and an internal decoder carrying the query's inferred `Output` type. Returned by `prepare`.

```ts
import { type BoundQuery, prepare, type QueryPreparationError } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import getUser from './get_user.sql'

const buildBoundQuery = (
  id: number,
): Effect.Effect<BoundQuery<{ id: number; name: string }, 'sqlite'>, QueryPreparationError> => prepare(getUser, { id })
```

### `QueryPreparationError`

A `Data.TaggedError('QueryPreparationError')` with required `cause: unknown` and `message: 'Failed to prepare the query'`. Produced when `StandardQueryV1` encoding throws or when the query dialect does not match `QueryExecutor.dialect` (checked before `execute` is called).

```ts
import { run } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import getUser from './get_user.sql'

const safeGetUser = (id: number) =>
  run(getUser, { id }).pipe(
    Effect.catchTag('QueryPreparationError', (error) =>
      Effect.fail({ reason: 'preparation_failed', cause: error.cause }),
    ),
  )
```

### `QueryExecutionError`

A `Data.TaggedError('QueryExecutionError')` with required `cause: unknown` and `message: 'Failed to execute the query'`. Returned by `QueryExecutor.execute` when the underlying database client fails.

```ts
import { QueryExecutionError, QueryExecutor } from '@totto2727/effect-reylo'
import { Effect, Layer } from 'effect'

const executorLayer = Layer.succeed(QueryExecutor, {
  dialect: 'postgres',
  execute: (statement) =>
    Effect.tryPromise({
      try: () => pool.query(statement.text, statement.values).then((res) => res.rows),
      catch: (cause) => new QueryExecutionError({ cause }),
    }),
})
```

### `QueryDecodeError`

A `Data.TaggedError('QueryDecodeError')` with required `cause: unknown` and `message: 'Failed to decode the query result'`. Produced when returned rows do not match the expected row shape, a selected column is missing, a column decoder throws, or the row count violates the query's cardinality (for example, `0` rows for a `one` query).

```ts
import { run } from '@totto2727/effect-reylo'
import { Effect } from 'effect'

import getUser from './get_user.sql'

const getUserOrMissing = (id: number) =>
  run(getUser, { id }).pipe(Effect.catchTag('QueryDecodeError', () => Effect.succeed('not_found')))
```

## Development

See [AGENTS.md](./AGENTS.md) for maintenance instructions.

## License

MIT
