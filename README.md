# @totto2727/effect-reylo

Minimal Effect v4 query execution for [Reylo](https://reylo.dev) `StandardQueryV1` queries, with ready-to-use adapters for Alchemy Cloudflare D1 (including atomic typed batching), Effect SQL (`effect/sql`), raw Promise-based Reylo clients, and `@effect/vitest` testing.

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

Build a service with `makeQueryRunner`, provide an adapter layer such as `@totto2727/effect-reylo/alchemy`, handle tagged errors with `Effect.catchTag`, and run at your application's composition root:

```ts
import { makeQueryRunner } from '@totto2727/effect-reylo'
import * as Alchemy from '@totto2727/effect-reylo/alchemy'
import { Effect } from 'effect'

import getUser from './get_user.sql'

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

const user = await Effect.runPromise(program.pipe(Effect.provide(Alchemy.layer(queryDatabaseClient))))
// { id: 1, name: 'Ada', active: true }
```

## Prerequisites and setup

Use an ESM project with Node.js 24 or newer, `effect` `^4.1.4`, and `reylo` `^0.12.0`:

```bash
vp add @totto2727/effect-reylo effect@^4.1.4 reylo@^0.12.0
```

Configure Reylo in your project so `.sql` imports produce `StandardQueryV1` / `Query` values. The root entry point has no database driver dependencies; import adapters and testing helpers from their dedicated subpaths.

## Adapters and testing layers

### Alchemy Cloudflare D1 (`@totto2727/effect-reylo/alchemy`)

Adapts Alchemy's Effect-native `QueryDatabaseClient` (`alchemy/Cloudflare/D1`), whose `prepare(sql).bind(...values).all()` and `batch(statements)` return Effects rather than Promises. Exports:

- `AlchemyD1ResultLike`, `AlchemyD1PreparedStatementLike`, `AlchemyD1ClientLike`, `AlchemyD1BatchClientLike`
- `make`, `layer`, `layerEffect` (provides `QueryExecutor` for single SQLite queries, capturing any client `R` context at Layer construction)
- `BatchExecutor`, `BatchTuple`, `BatchResults`, `BatchRunner`, `makeBatch`, `batchLayer`, `batchLayerEffect`, `runBatch`, `makeBatchRunner` (atomic typed SQLite D1 batching decoded through each `BoundQuery`'s `StandardQueryV1` decoder)

Single queries and atomic D1 batches with Layer composition:

```ts
import { makeQueryRunner, prepare } from '@totto2727/effect-reylo'
import * as Alchemy from '@totto2727/effect-reylo/alchemy'
import { QueryDatabase } from 'alchemy/Cloudflare/D1'
import { Effect, Layer } from 'effect'

import getUser from './get_user.sql'
import insertAudit from './insert_audit.sql'

const makeUserService = Effect.gen(function* () {
  const runQuery = yield* makeQueryRunner
  const runBatch = yield* Alchemy.makeBatchRunner
  return {
    createAuditAndLoadUser: (id: number) =>
      Effect.gen(function* () {
        const auditStatement = yield* prepare(insertAudit, { id })
        const userStatement = yield* prepare(getUser, { id })
        const [, user] = yield* runBatch([auditStatement, userStatement])
        return user
      }),
    getUser: (id: number) => runQuery(getUser, { id }),
  }
})

const D1ClientEffect = QueryDatabase.bind(Database)
const D1Layer = Alchemy.layerEffect(D1ClientEffect).pipe(Layer.provideMerge(Alchemy.batchLayerEffect(D1ClientEffect)))
```

### Effect SQL (`@totto2727/effect-reylo/sql`)

Exports `make` and `layer` to adapt Effect v4's `SqlClient` (`effect/sql`) for any dialect (`'sqlite'`, `'postgres'`, `'mysql'`, etc.). Because it disables column-name transforms via `sql.withoutTransforms()`, any `@effect/sql-*` driver (`@effect/sql-d1`, `@effect/sql-libsql`, `@effect/sql-sqlite-node`, `@effect/sql-pg`, `@effect/sql-mysql2`) works out of the box through Layer composition.

```ts
import { PgClient } from '@effect/sql-pg'
import { makeQueryRunner } from '@totto2727/effect-reylo'
import * as Sql from '@totto2727/effect-reylo/sql'
import { Effect, Layer } from 'effect'

import getUser from './get_user.sql'

const makeUserService = Effect.gen(function* () {
  const runQuery = yield* makeQueryRunner
  return { getUser: (id: number) => runQuery(getUser, { id }) }
})

const PgLayer = PgClient.layer({ url: process.env.DATABASE_URL })
const QueryLayer = Sql.layer('postgres').pipe(Layer.provideMerge(PgLayer))

const user = await Effect.runPromise(
  Effect.flatMap(makeUserService, (users) => users.getUser(1)).pipe(Effect.provide(QueryLayer)),
)
```

### Raw Promise-based Reylo Clients (`@totto2727/effect-reylo/promise`)

Thin Effect wrappers delegating directly to Reylo's native `query.run(client, ...input)` and `batch(client, queries)` via `Effect.tryPromise` (mapping rejections to `QueryExecutionError`), preserving full Reylo `ClientFor<D>` and `BatchClient` type safety without duplicating driver logic. Use this with raw Cloudflare `D1Database`, `@libsql/client`, Turso, `better-sqlite3`, Postgres, or MySQL clients.

Exports `runWithClient`, `makeClientRunner`, and `runBatchWithClient`:

```ts
import { createClient } from '@libsql/client'
import { makeClientRunner, runBatchWithClient, runWithClient } from '@totto2727/effect-reylo/promise'
import { Effect } from 'effect'

import getUser from './get_user.sql'

const client = createClient({
  authToken: process.env.TURSO_AUTH_TOKEN,
  url: process.env.TURSO_DATABASE_URL,
})

const runSqlite = makeClientRunner<'sqlite'>(client)

const program = Effect.gen(function* () {
  const single = yield* runWithClient(client, getUser, { id: 1 })
  const viaRunner = yield* runSqlite(getUser, { id: 2 })
  const [first, second] = yield* runBatchWithClient(client, [
    getUser.bindParams({ id: 1 }),
    getUser.bindParams({ id: 2 }),
  ])
  return { first, second, single, viaRunner }
})
```

### Testing (`@totto2727/effect-reylo/testing`)

Exports `QueryRecorder`, `StubExecutorOptions`, `layer`, `layerRows`, `layerQueue`, and `layerError` for `@effect/vitest`. Override `QueryExecutor` via `Layer.provideMerge` without adding test flags to production services, and assert executed SQL statements with `QueryRecorder`.

```ts
import { describe, expect, layer } from '@effect/vitest'
import { QueryExecutionError } from '@totto2727/effect-reylo'
import * as Testing from '@totto2727/effect-reylo/testing'
import { Effect, Layer } from 'effect'

import { UserRepository, UserRepositoryLayer } from './user-repository.ts'

describe('UserRepository', () => {
  const testLayer = UserRepositoryLayer.pipe(
    Layer.provideMerge(Testing.layerRows('sqlite', [{ active: 1, id: 1, name: 'Ada' }])),
  )

  layer(testLayer)((it) => {
    it.effect('loads a user and records the SQL statement', () =>
      Effect.gen(function* () {
        const repo = yield* UserRepository
        const recorder = yield* Testing.QueryRecorder
        yield* recorder.clear

        const user = yield* repo.getUser(1)
        const statements = yield* recorder.recorded

        expect(user).toStrictEqual({ active: true, id: 1, name: 'Ada' })
        expect(statements).toStrictEqual([{ text: 'select id, name, active from users where id = ?', values: [1] }])
      }),
    )
  })

  const queueLayer = UserRepositoryLayer.pipe(
    Layer.provideMerge(
      Testing.layerQueue('sqlite', [
        [{ active: 1, id: 1, name: 'Ada' }],
        new QueryExecutionError({ cause: 'connection lost' }),
      ]),
    ),
  )

  layer(queueLayer)((it) => {
    it.effect('replays fixture rows and execution failures in order', () =>
      Effect.gen(function* () {
        const repo = yield* UserRepository
        const first = yield* repo.getUser(1)
        const error = yield* repo.getUser(2).pipe(Effect.flip)

        expect(first.name).toBe('Ada')
        expect(error).toBeInstanceOf(QueryExecutionError)
      }),
    )
  })
})
```

## API

### `QueryExecutor`

An Effect `Context.Service` (`@totto2727/effect-reylo/QueryExecutor`) that connects query execution to an Effect-native database client. Its shape has two members:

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

Lazily encodes a `StandardQueryV1` query into a `BoundQuery` without requiring `QueryExecutor` or executing database work. Encoding runs only when the Effect is evaluated. Use `prepare` with `@totto2727/effect-reylo/alchemy`'s `runBatch` / `makeBatchRunner` or any application-owned native batch API.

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
      Effect.fail({ cause: error.cause, reason: 'preparation_failed' }),
    ),
  )
```

### `QueryExecutionError`

A `Data.TaggedError('QueryExecutionError')` with required `cause: unknown` and `message: 'Failed to execute the query'`. Returned by `QueryExecutor.execute`, `BatchExecutor.batch`, or `@totto2727/effect-reylo/promise` when the underlying database client fails.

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

A `Data.TaggedError('QueryDecodeError')` with required `cause: unknown` and `message: 'Failed to decode the query result'`. Produced when returned rows do not match the expected row shape, a selected column is missing, a column decoder throws, a batch result count mismatches, or the row count violates the query's cardinality (for example, `0` rows for a `one` query).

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
