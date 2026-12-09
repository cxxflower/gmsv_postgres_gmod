# Remaining tasks

Short checklist of what is **not implemented / verified yet**. Current async helpers, PostgreSQL prepared-statement reuse, `clear_prepared`, `postgres.transaction`, `SQLSTATE 26000` recovery, test isolation, and documentation fixes are already implemented.

## Verification

- [ ] Run smoke tests in a real Garry's Mod server.
  - `postgres.async`, `postgres.await`, `postgres.transaction`
  - `libgit2.async`, `libgit2.await` (in `gmsv_libgit2_gmod`)
  - `_drain`, hooks, module loading, multiple concurrent coroutines
  - `coroutine.yield across C-call boundary`
  - `nil, err`, `postgres.NULL`, optional arguments
  - rollback on sync and async errors
  - connection pooling
  - `prepare`, `query_prepared`, `exec_prepared`, `clear_prepared`
  - currently blocked at `register_async_helpers`, so the real-GMod checks above are not reached

### Real-GMod smoke blocker and plan

**Reproduced blocker.** `register_async_helpers` fails with `attempt to call a table value`, printed from `lua.pcall(...)`. The error occurs before the loaded Lua chunk starts; a minimal chunk containing only `return` reproduces it. `lua_type(-1) == 6` immediately before pcall (function), `nargs` `0` / `1`, `nresults` `0`, `errfunc` `0`, `lua.load_buffer`, `lua.load_string`, `debug.traceback`, `nargs=1` with a pushed table, and `nargs=0`, have all been checked. `ErrorNoHaltWithStack`, `debug.traceback`, `print`, `require`, `setmetatable`, `unpack`, `pcall`, and `coroutine` globals are present; `print` and Lua `pcall(require, ...)` themselves work. Conflicting `gitrepo_commit` and `darkrpmodification` addons were removed in a temporary container, matching `sandbox` + `gm_construct` was used, and a separate temporary PostgreSQL 16 container was provided. `_G.postgres` can exist even when async registration failed; `postgres.async` remains `nil`.

**Plan.**
- [ ] Minimal real-GMod regression: `pcall(function() end)`, `pcall(print, "x")`, `pcall(loadstring("return"))`, `pcall(loadstring("local M=..."), {})`, `pcall(loadstring("local M=...; M.x=1"), {})`, plus `require("postgres")`, in a clean `gmod-server:x64-latest` container.
- [ ] Identify whether `lua.pcall` fails inside `gmod13_open`, because it is called by `require`, because a stack value is wrong, or because this GMod Lua shared `lua_pcall` binding/path needs a different registration pattern.
- [ ] Try registering `register_async_helpers` after `lua.set_global`, and as an `Initialize` hook callback, if pcall cannot run safely inside `gmod13_open`.
- [ ] Compare working GMod binary-module `lua.load_buffer` + pcall registration examples; inspect `lua_stack_guard!`, `lua_remove`, `lua_insert`, and stack top before/after `lua.load_string` / `lua.load_buffer`.
- [ ] Once async registration works, run full real-GMod `[PGSMOKE]`: `postgres.async`, `postgres.await`, query, exec, `prepare`, `PreparedStatement:query`, `PreparedStatement:exec`, `PreparedStatement:close`, `query_prepared`, `exec_prepared`, `clear_prepared`, `postgres.transaction`, nested transaction rollback, sync/async rollback, `postgres.NULL`, optional args, pool reuse, dirty reset, bad-connect capacity, cancellation, `_drain`, hooks, concurrent coroutines, `coroutine.yield across C-call boundary`, and `nil, err`.
- [ ] Verify `setmetatable`-free nested-transaction tracking in GMod; current standalone Lua + Rust checks passed.
- [ ] Re-run `RUSTC_BOOTSTRAP=1 cargo test --all-targets` + `TEST_DATABASE_URL=... cargo test --all-targets`, release build, real schema change / `SQLSTATE 26000`, and clean up temp containers/files.

- [x] Run `cargo test --all-targets`, not only `cargo test --lib`.
- [ ] Build/test with pinned Rust nightly, not stable + `RUSTC_BOOTSTRAP=1`.
- [ ] Build release artifacts for Linux/Windows x86/x64.
- [ ] Test a real schema change and verify `SQLSTATE 26000` retry vs. other PostgreSQL errors.

## `gmsv_postgres_gmod`

- [ ] **Proactive prepared-cache invalidation.** Currently only `SQLSTATE 26000` triggers remove + re-prepare + one retry for `query_prepared` / `exec_prepared`. Not covered:
  - DDL / schema changes
  - `DISCARD ALL`, `DEALLOCATE`, external schema changes
  - reconnect / reset
  - failed-transaction invalidation
  - stale cached metadata returned by `prepare`; `db:clear_prepared()` is currently manual
- [x] **Named `PreparedStatement`.**
  - persistent Lua handle
  - `stmt:query`, `stmt:exec`, `stmt:close`
  - server-side named `PREPARE` / `EXECUTE` / `DEALLOCATE`
  - cache keys exact SQL per connection
- [x] **Nested transactions.** Nested `postgres.transaction` calls use `SAVEPOINT`, `RELEASE SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, with inner rollback independent from the outer transaction.
- [ ] **Cancellation rework.**
  - [x] `task:cancel()` marks pending tasks cancelled and discards eventual results
  - [x] in-flight conn queries registered by `task_id` receive PostgreSQL `CancelToken` cancel requests (`CancelToken` wiring)
  - [x] `task:cancel()` automatically sends conn query cancel; this is distinct from only `conn:cancel_request()`
  - [x] cancelled conn query errors attempt transaction `ROLLBACK` (best effort)
  - [ ] no `JoinHandle::abort`
  - [ ] no guarantee that side effects did not happen
  - [ ] no guarantee that cancel reaches the server before a query completes
  - [ ] no automatic rollback for side effects already committed / non-query tasks
  - `conn:cancel_request()` also exists separately
- [x] **Shutdown rework.**
  - `shutdown()` marks pending tasks cancelled and sends in-flight cancels
  - Tokio runtime `shutdown_timeout` (5s) and worker joining
  - completion draining, progress/result cleanup, and pending-result cleanup
  - pending callback references are collected and Lua registry references are dereferenced by `gmod13_close`
  - in-flight jobs that outlive the shutdown timeout are dropped by Tokio; no new tasks are spawned after shutdown
- [ ] **Progress events.** `task:progress()` exists, but detailed progress is not emitted.
- [ ] **Result metadata.** `query(..., { columns = true })` returns `name`, `type`, `type_oid`, `type_schema`, `table_oid`, `column_id`, `type_modifier` when at least one row is returned. `PreparedStatement::info()` exposes `Statement::params`, `Statement::columns`, `Column::name`, `Column::type`, `Column::table_oid`, `Column::column_id`, `Column::type_modifier`, plus type schema/oid details. Still not exposed: metadata for `query(..., { columns = true })` when zero rows are returned, nullability, and always-on result metadata.
- [ ] **Sled / SQLite backend**, if needed. It is separate from this PostgreSQL module.

## `gmsv_libgit2_gmod`

- [ ] **Cancellation rework.**
  - `task:cancel()` only sets an `AtomicBool` and discards eventual results; it does not guarantee stopping an in-flight operation
  - `Remote::stop` exists in `git2` but is not called
  - no `JoinHandle` abort
  - no automatic rollback of repository side effects
  - cancellation currently relies on libgit2 callbacks checking the flag
- [ ] **Stepped remote operations.** Consider `Remote::connect_auth`, `Remote::download`, `Remote::update_tips`, `Remote::stop`, `Remote::disconnect`, `Remote::stats`, instead of convenience `fetch` / `push` / `pull`.
- [ ] **Shutdown rework.**
  - `shutdown()` only signals the flag
  - no worker joining
  - no shutdown/job draining
  - no Lua registry-reference release
  - worker-loop shutdown/job handling should be checked
- [ ] **Progress events.** `task:progress()` exists, but transfer progress is not emitted. Current `transfer_progress` callback only checks cancellation.
- [ ] **Runtime reduction**, only if justified by measurements. Scratch tests did not show that replacing the existing blocking-job pool with `futures::executor::ThreadPool` reduces size; async runtimes do not make blocking libgit2 operations async.
- [ ] **Smaller optional APIs**, if needed: `open_ext`, `init_ext`, nested async helpers, custom ODB / refdb / transport, named remote handles.
- [ ] **Named / persistent prepared statements:** not applicable to LibGit2; prepared statements belong to `gmsv_postgres_gmod`.

## Explicitly not chosen

- [ ] Replace current Tokio runtime with `current_thread`, `smol`, `async-std`, `futures`, or `iced`.
  - `gmsv_postgres` already uses Tokio.
  - `current_thread` requires correctly pumping the runtime in `_drain`.
  - full no-Tokio operation requires replacing sockets, TLS, DNS, timeouts, spawning, pooling, and `tokio-postgres` transport.
  - scratch tests showed no automatic size win.
- [ ] Rewrite callback API in existing methods. `postgres.async`, `postgres.await`, `libgit2.async`, `libgit2.await`, and `postgres.transaction` can provide linear Lua on top of callbacks without changing every async method.
- [ ] Claim full correctness without testing real Garry's Mod and relevant production PostgreSQL / Git workflows.
