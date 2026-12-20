# @totto2727/effect-reylo

Minimal Effect v4 query execution wrapper built purely on `reylo` (`^0.12.0`) `StandardQueryV1`, with subpath adapters for Alchemy Cloudflare D1 (including atomic typed batching), Effect SQL (`effect/sql`), raw Promise-based Reylo clients, and `@effect/vitest` testing, published as ESM-only via Vite+.

## Commands

Run from the repository root with Node.js 24, pnpm (`packageManager`), and `vp` on `PATH` (`nix develop` adds `nixfmt` and runs `vp config`):

- `vp install --frozen-lockfile`: Install locked dependencies.
- `vp run check`: Format, lint (`@totto2727/oxlint/preset/library`), and strict TypeScript check (`vp check`).
- `vp run fix`: Apply formatting and supported lint fixes (`vp check --fix`).
- `vp run test`: Run Vitest (`@effect/vitest`) tests under `src/`.
- `vp run build`: Build ESM output and `.d.ts` declarations to `dist/` via `vp pack`.
- `vp run ci`: Run `check`, `test`, and `build` in parallel.

## Principles and boundaries

- Use only `reylo` `StandardQueryV1` (`~standard.query`: `dialect`, `text`, `encode`, `columns`, `output`, `decode`). Keep the root entry point (`.`) free of database driver dependencies.
- Do not re-implement Promise-based database drivers already supported by Reylo (`query.run` / `batch`); use `./promise` to wrap raw Promise-based Reylo clients directly.
- Keep public exports in `src/query.ts` limited to `SqlStatement`, `BoundQuery`, `QueryPreparationError`, `QueryExecutionError`, `QueryDecodeError`, `QueryExecutor`, `prepare`, `run`, and `makeQueryRunner`.
- Expose adapters and testing layers through dedicated subpath exports: `./alchemy` (`src/alchemy.ts`), `./promise` (`src/promise.ts`), `./sql` (`src/sql.ts`), and `./testing` (`src/testing.ts`).
- Reject executor/query dialect mismatches with `QueryPreparationError` before calling `executor.execute`.
- Keep `QueryExecutor` and `BatchExecutor` as explicit Effect service requirements; applications own connections, transactions, and resource lifetimes.
- Keep `package.json` `exports` aligned with `dist/*.d.ts` (`types` before `import`) and `dist/*.js`.
- Keep formatter/linter ignores synchronized with `.gitignore` via `@totto2727/gitignore-patterns` in `vite.config.ts`.
- Keep `pnpm-workspace.yaml` `minimumReleaseAge: 1440` (`minimumReleaseAgeStrict: true`) and Vite+ catalog/overrides intact.
- Keep `AGENTS.md` canonical (do not add `CLAUDE.md`) and keep scratch packs under ignored `tmp/`.
- Do not modify CI/publication workflows or enable `publish.yml.disabled` without explicit approval.
