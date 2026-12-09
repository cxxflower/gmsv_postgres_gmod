# gmsv_postgres

A server-side Garry's Mod binary module (`gmsv`) for working with PostgreSQL from Lua.

- Stack: Rust + [gmod-rs](https://github.com/WilliamVenner/gmod-rs) + [tokio-postgres](https://crates.io/crates/tokio-postgres).
- Async I/O: queries run in the background (Tokio runtime), the server Lua thread is not blocked.
- No external `psql`/libpq at module runtime: the PostgreSQL driver is implemented in Rust (`tokio-postgres`).
- Non-blocking task-style API: methods return a `Task`, result can be obtained via callback or `task:poll()`.

> A similar idea exists in [MySQLOO](https://github.com/FredyH/MySQLOO) (MySQL), but this module is for PostgreSQL and written in Rust.

## Contents

- [Установка](#установка)
- [Сборка](#сборка)
- [Модель работы](#модель-работы)
- [Покрытие API](#покрытие-api)
- [Lua API: глобальный модуль](#lua-api-глобальный-модуль)
- [Lua API: Task](#lua-api-task)
- [Lua API: Connection](#lua-api-connection)
- [Примеры для GMod-сервера](#примеры-для-gmod-сервера)
- [Типы и параметры](#типы-и-параметры)
- [Ограничения и безопасность](#ограничения-и-безопасность)

## Installation

1. Соберите модуль под нужную платформу (см. [Сборка](#сборка)).
2. Переименуйте файл по правилам именования бинарных модулей GMod.
3. Положите файл в `garrysmod/lua/bin/`.
4. Загрузите в Lua: `require("postgres")`.

| Platform | Build target | Build artifact | Имя в `garrysmod/lua/bin/` |
|---|---|---|---|
| Linux x64 (`x86-64` branch) | `x86_64-unknown-linux-gnu` | `libgmsv_postgres.so` | `gmsv_postgres_linux64.dll` |
| Linux x86 (main) | `i686-unknown-linux-gnu` | `libgmsv_postgres.so` | `gmsv_postgres_linux.dll` |
| Windows x64 (`x86-64` branch) | `x86_64-pc-windows-msvc` | `gmsv_postgres.dll` | `gmsv_postgres_win64.dll` |
| Windows x86 (main) | `i686-pc-windows-msvc` | `gmsv_postgres.dll` | `gmsv_postgres_win32.dll` |

> Important: по соглашению GMod на Linux/macOS модуль тоже кладётся с расширением `.dll` (фактически это `.so`).

Check after installation:

```lua
-- lua/autorun/server/postgres_check.lua
require("postgres")

print("[postgres] version:", util.TableToJSON(postgres.version()))
print("[postgres] NULL sentinel:", tostring(postgres.NULL))
```

## Build

Requirements:

- Rust nightly (gmod-rs uses a nightly feature).
- Target toolchain for the selected platform.

Commands:

```bash
# Linux x64
cargo build --release --target x86_64-unknown-linux-gnu

# Linux x86
cargo build --release --target i686-unknown-linux-gnu

# Windows x64
cargo build --release --target x86_64-pc-windows-msvc

# Windows x86
cargo build --release --target i686-pc-windows-msvc
```

Build notes:

- TLS реализован через `rustls` (без зависимости на системный OpenSSL для TLS-клиента).
- На Linux системный `glibc` остаётся системной зависимостью среды запуска (это нормально для бинарного модуля GMod).
- `rust-toolchain.toml` фиксирует nightly.

## How it works

### Asynchronous (non-blocking)

All operations (`connect`, `query`, `exec`, `begin`, ...) run in the background and return a `Task` object immediately.

```lua
require("postgres")

local task = postgres.connect("host=127.0.0.1 user=gmod password=secret dbname=gmod")

hook.Add("Think", "pg_connect_poll", function()
    local status, value = task:poll()
    if status == "pending" then return end

    hook.Remove("Think", "pg_connect_poll")

    if status == "ok" then
        local db = value
        print("Подключено, id:", db:id())
    else
        print("Ошибка:", istable(value) and value.message or tostring(value))
    end
end)
```

You can also pass a callback: the module registers a `Think` hook (`gmsv_postgres_drain`) and calls the callback on the main thread.

```lua
require("postgres")

postgres.connect("host=127.0.0.1 user=gmod password=secret dbname=gmod", function(db, err)
    if err then
        ErrorNoHalt("[postgres] " .. err.message .. "\n")
        return
    end

    print("Подключено:", db:id())
end)
```

### Linear code: `async` + `await`

`postgres.async` runs a function in a coroutine. `postgres.await` accepts a function which receives one `done` callback; it returns the callback arguments unchanged. Postgres async operations call `done(value, nil)` or `done(nil, err)`.

```lua
local function await_query(db, sql, params)
    return postgres.await(function(done)
        return db:query(sql, params or {}, done)
    end)
end

postgres.async(function()
    local db, err = postgres.await(function(done)
        return postgres.connect("host=127.0.0.1 user=gmod dbname=gmod", done)
    end)
    assert(not err, err and err.message or "connect failed")

    local rows, query_err = await_query(db, "SELECT id, name FROM players WHERE id = $1", { 10 })
    assert(not query_err, query_err and query_err.message or "query failed")

    for _, row in ipairs(rows) do
        print(row.id, row.name)
    end

    db:close()
end)
```

Transactions no longer need nested callbacks. `postgres.transaction` (inside `postgres.async`) runs `BEGIN` / `COMMIT`, and runs `ROLLBACK` when `fn` throws, returns `nil, err`, or `COMMIT` fails. Inside `fn`, check `nil, err` from `postgres.await`, then throw or return `nil, err`; an async `(nil, err)` that is not checked cannot automatically trigger rollback. Nested `postgres.transaction` calls use `SAVEPOINT` / `RELEASE SAVEPOINT`, with `ROLLBACK TO SAVEPOINT` + `RELEASE SAVEPOINT` on inner failure.

```lua
postgres.async(function()
    local db, err = postgres.await(function(cb) return postgres.connect(connstr, cb) end)
    assert(not err, err and err.message or err)

    local _, tx_err, rollback_err = postgres.transaction(db, function(db)
        local _result, exec_err = postgres.await(function(cb)
            return db:exec("UPDATE bank SET balance = balance - 100 WHERE id = $1", { 1 }, cb)
        end)
        if exec_err then return nil, exec_err end

        local _result2, exec_err2 = postgres.await(function(cb)
            return db:exec("UPDATE bank SET balance = balance + 100 WHERE id = $1", { 2 }, cb)
        end)
        if exec_err2 then return nil, exec_err2 end

        return true
    end)

    db:close()
    assert(not tx_err, tx_err and tx_err.message or tx_err)
    assert(not rollback_err, rollback_err and rollback_err.message or rollback_err)
end)
```

### Возврат ошибок

- Синхронные ошибки аргументов: обычно `nil, err`.
- Ошибки async-операций: приходят как второй аргумент callback’а или как результат `task:poll()` со статусом `"error"`.
- Ошибка — таблица вида:

```lua
{
    code = "db_error",      -- код модуля/драйвера
    class = "postgres",
    message = "...",        -- текст ошибки
    db_code = "23505",      -- SQLSTATE (если ошибка от PostgreSQL)
    detail = "...",         -- опционально
    hint = "...",           -- опционально
    table = "...",          -- опционально
    column = "...",         -- опционально
    constraint = "...",     -- опционально
    schema = "..."          -- опционально
}
```

Example:

```lua
db:exec("INSERT INTO users(id) VALUES ($1)", { 1 }, function(_, err)
    if err then
        print(err.code, err.db_code, err.message)
        if err.constraint then print("constraint:", err.constraint) end
    end
end)
```

### Параметры и SQL

Используйте параметризованные запросы (`$1`, `$2`, ...). Не склеивайте SQL строками из пользовательского ввода.

```lua
-- ПРАВИЛЬНО
db:query("SELECT * FROM users WHERE steamid64 = $1", { ply:SteamID64() })

-- НЕПРАВИЛЬНО (SQL injection)
db:query("SELECT * FROM users WHERE steamid64 = '" .. ply:SteamID64() .. "'")
```

## API coverage

| Область | Реализовано | Не реализовано / примечания |
|---|---|---|
| Загрузка модуля | `gmod13_open/close`, глобальная таблица `postgres`, auto-drain Think hook | — |
| Async | Tokio runtime, `Task` (`poll/cancel/is_done/progress/id`), callback на main thread | Детальный стриминг прогресса операций (API есть, события пока не публикуются) |
| Подключение | `connect(connstr, opts?)`, override host/port/user/password/dbname/`application_name`/`connect_timeout`, `tls=require/disable` (rustls), `root_cert`, `client_cert/client_key` | `tls=prefer` ведёт себя как `require` |
| Запросы | `query`, `query_one`, `exec`, `prepare`, `query_prepared`, `exec_prepared`, `simple_query`, `batch`; persistent `PreparedStatement`; per-connection prepared cache keyed by SQL; `clear_prepared` | Курсоры/портальная постраничная выборка, automatic schema invalidation |
| Параметры | `$1..$n`, `postgres.NULL`, bool/int/float/string, Lua table -> JSON/JSONB, bytes/bytea, `postgres.typed(...)` | SQL arrays как отдельный wire-тип (можно передавать через JSON/SQL) |
| Результаты | map-строки, `as_arrays`, `columns` metadata, JSON/UUID/date/time/timestamp/bytea | Стриминг больших результатов chunk-by-chunk |
| Транзакции | `begin/commit/rollback/savepoint/release_savepoint/rollback_to`; `postgres.transaction` helper с автоматическим rollback; nested transactions через `SAVEPOINT` helper | — |
| LISTEN/NOTIFY | `listen/unlisten/notify`, `poll_notifications()` (очередь, заполняется из connection loop) | Высокоуровневый callback/stream API поверх очереди |
| Pool | `create_pool`, `pool:acquire/status/close` (собственный пул, reuse соединений) | Автопрогрев/healthcheck hooks |
| Утилиты | `version`, `quote_ident/quote_literal`, `json_encode/json_decode`, `ping`, `close/is_closed/id`, `copy_in/copy_out`, `cancel_request`, `backend_pid` | отдельный server-side cancel token object |

## Lua API: глобальный модуль

Загрузка:

```lua
require("postgres")
```

После `require("postgres")` в глобальном пространстве доступна таблица `postgres`.

### `postgres.version()`

Возвращает версию модуля и имя драйвера.

**Returns:** `{ module = "0.1.0", driver = "tokio-postgres" }`

```lua
local v = postgres.version()
print(v.module, v.driver)
```

### `postgres.NULL`

Sentinel для SQL `NULL` в параметрах. Полезно, когда нужно передать именно NULL.

```lua
db:exec("INSERT INTO notes(title, body) VALUES ($1, $2)", { "test", postgres.NULL })
```

```lua
local body = nil
db:exec("UPDATE notes SET body = $1 WHERE id = $2", { body == nil and postgres.NULL or body, 10 })
```

### `postgres.connect(connstr, opts?)`

Подключается к PostgreSQL.

**Parameters:**
- `connstr` (`string`) — строка подключения (`host=... port=... user=... password=... dbname=...`) или PostgreSQL URI.
- `opts` (`table`, опционально):
  - `host`, `port`, `user`, `password`, `dbname`, `application_name`
  - `connect_timeout` (`number`, секунды)
  - `tls` / `ssl` (`string`): `"disable"` (по умолчанию) или `"require"`

**Returns:** `Task` (результат `ok` — `Connection`).

```lua
postgres.connect("host=127.0.0.1 port=5432 user=gmod password=secret dbname=gmod", function(db, err)
    if err then print(err.message) return end
    print("connected:", db:id())
end)
```

```lua
-- Параметры можно переопределить через opts
postgres.connect("host=127.0.0.1 dbname=gmod", {
    user = "gmod",
    password = "secret",
    application_name = "gmod-server-1",
    connect_timeout = 5,
    tls = "require",
}, function(db, err)
    if err then print(err.message) return end
end)
```

```lua
-- Вариант без callback
local t = postgres.connect("host=127.0.0.1 user=gmod dbname=gmod")
-- опросить t:poll() в таймере/Think
```

### `postgres.quote_ident(name)`

Экранирует SQL-идентификатор (имя таблицы/колонки). Возвращает строку в двойных кавычках.

**Parameters:** `name` (`string`)

**Returns:** `string`

```lua
local col = postgres.quote_ident("user name")
print(col) -- "user name"
```

```lua
local tableName = postgres.quote_ident("my_table")
db:query("SELECT * FROM " .. tableName .. " WHERE id = $1", { 1 })
```

### `postgres.quote_literal(value)`

Экранирует SQL-литерал (строку). Для обычных значений предпочтительнее параметры `$1`.

**Parameters:** `value` (`string`)

**Returns:** `string`

```lua
print(postgres.quote_literal("o'clock")) -- 'o''clock'
```

```lua
local who = postgres.quote_literal("O'Brien")
db:query("SELECT " .. who .. " AS name")
```

### `postgres._drain()`

Внутренняя функция. Вызывается автоматически хуком `Think` (`gmsv_postgres_drain`). Можно вызвать вручную, если вы управляете циклом сами.

```lua
hook.Add("Think", "gmsv_postgres_drain", function()
    postgres._drain()
end)
```

## Lua API: Task

Любая async-операция возвращает `Task`.

### `task:poll()`

Проверяет состояние задачи (неблокирующе).

**Returns:**
- `"pending"` — ещё выполняется.
- `"ok", result` — завершено успешно.
- `"error", err` — ошибка (`err` — таблица).
- `"cancelled", err` — отменено.
- `"gone"` — состояние задачи не найдено/уже забрано.

```lua
local t = db:query("SELECT 1 AS ok")

timer.Create("poll_q", 0.05, 0, function()
    local status, res = t:poll()
    if status == "pending" then return end
    timer.Remove("poll_q")

    if status == "ok" then PrintTable(res)
    else print(status, istable(res) and res.message or tostring(res)) end
end)
```

```lua
local status, value = task:poll()
if status == "ok" then
    -- value: rows / connection / result table / bool
end
```

### `task:cancel()`

Запрашивает отмену задачи. Для in-flight conn query (`query`, `exec`, `query_one`, `query_prepared`, `exec_prepared`, `PreparedStatement:query`, `PreparedStatement:exec`) отправляется PostgreSQL `CancelToken` cancel request; при отменённой ошибке conn query делается попытка `ROLLBACK`. Callback получает `"cancelled"`, а уже произошедшие side effects автоматически не отменяются и не гарантируются; это best-effort cancellation, не abort async runtime job.

**Returns:** `boolean`

```lua
local t = db:query("SELECT pg_sleep(10)")
t:cancel()
```

### `task:is_done()`

Проверяет, завершена ли задача.

**Returns:** `boolean`

```lua
if task:is_done() then
    print("done")
end
```

### `task:progress()`

Возвращает накопленные события прогресса (если есть) и очищает буфер.

**Returns:** `table` (массив)

```lua
local events = task:progress()
for _, e in ipairs(events) do PrintTable(e) end
```

### `task:id()`

Возвращает числовой ID задачи.

**Returns:** `number`

```lua
local t = db:query("SELECT 1")
print("task id:", t:id())
```

### `postgres.create_pool(connstr, opts?)`

Создаёт пул соединений (собственный reusable pool).

```lua
local pool = postgres.create_pool("host=127.0.0.1 user=gmod dbname=gmod password=secret", {
    max_size = 5,
    tls = "disable",
})

pool:acquire(function(db, err)
    if err then print(err.message) return end
    db:query("SELECT 1", function(rows) PrintTable(rows) end)
end)

print(util.TableToJSON(pool:status()))
```

## Lua API: Pool

- `pool:acquire()` -> `Task<Connection>`
- `pool:status()` -> `{ max_size, idle, available, in_use }`
- `pool:close()` / `pool:id()`

## Lua API: Connection

Объект `Connection` возвращается в успешном результате `postgres.connect(...)`.

Все методы, возвращающие `Task`, можно вызывать:
- с callback последним аргументом: `db:query(sql, params, function(rows, err) end)`
- или без callback и опрашивать `task:poll()`.

### `conn:id()`

Внутренний ID соединения.

**Returns:** `number`

```lua
print(db:id())
```

### `conn:is_closed()`

Проверяет, закрыто ли соединение.

**Returns:** `boolean`

```lua
if db:is_closed() then
    print("connection closed")
end
```

### `conn:close()`

Закрывает handle соединения на стороне модуля.

**Returns:** `boolean`

```lua
db:close()
```

```lua
local ok = db:close()
print("closed:", ok)
```

### `conn:ping()`

Проверяет, что соединение живо (`SELECT 1`).

**Returns:** `Task<bool>`

```lua
db:ping(function(ok, err)
    if err then print("ping failed:", err.message) return end
    print("ping ok:", ok)
end)
```

### `conn:query(sql, params?, opts?)`

Выполняет SQL-запрос и возвращает строки.

**Parameters:**
- `sql` (`string`)
- `params` (`table`, опционально) — массив параметров для `$1..$n`
- `opts` (`table`, опционально):
  - `as_arrays` (`boolean`) — вернуть каждую строку массивом значений, а не map
  - `columns` (`boolean`) — вернуть `{ columns = [...], rows = [...] }`

**Returns:** `Task<table>`

```lua
db:query("SELECT id, name FROM players WHERE score >= $1 ORDER BY score DESC", { 100 }, function(rows, err)
    if err then print(err.message) return end
    for _, row in ipairs(rows) do
        print(row.id, row.name)
    end
end)
```

```lua
-- Метаданные колонок + строки
db:query("SELECT id, name FROM players", {}, { columns = true }, function(res, err)
    if err then return end
    PrintTable(res.columns)
    PrintTable(res.rows)
end)
```

```lua
-- Строки массивами (удобно для компактного формата)
db:query("SELECT id, name FROM players", nil, { as_arrays = true }, function(rows)
    PrintTable(rows) -- { {1, "Alice"}, {2, "Bob"} }
end)
```

### `conn:query_one(sql, params?)`

Возвращает одну строку или `nil`.

**Parameters:** `sql`, `params?`

**Returns:** `Task<table|nil>`

```lua
db:query_one("SELECT * FROM players WHERE steamid64 = $1", { ply:SteamID64() }, function(row, err)
    if err then print(err.message) return end
    if not row then print("не найдено") return end
    print(row.name)
end)
```

```lua
db:query_one("SELECT now() AS now", function(row)
    if row then print(row.now) end
end)
```

### `conn:exec(sql, params?)`

Выполняет команду без выборки строк (INSERT/UPDATE/DELETE/DDL).

**Parameters:** `sql`, `params?`

**Returns:** `Task<table>` (`{ affected_rows = number }`)

```lua
db:exec("INSERT INTO players(steamid64, name) VALUES ($1, $2)", {
    ply:SteamID64(),
    ply:Nick(),
}, function(res, err)
    if err then print(err.message) return end
    print("rows:", res.affected_rows)
end)
```

```lua
db:exec("DELETE FROM sessions WHERE expires_at < now()", function(res)
    print("deleted:", res.affected_rows)
end)
```

### `conn:prepare(sql)`

Creates a persistent named `PreparedStatement`. SQL uses `$1`, `$2`, ... placeholders. The connection caches the `tokio-postgres` `Statement`, and `stmt:close()` removes that cache entry and explicitly runs server-side `DEALLOCATE`.

**Parameters:** `sql` (`string`)

**Returns:** `Task<PreparedStatement>`

```lua
db:prepare("SELECT id, name FROM players WHERE id = $1", function(stmt, err)
    if err then print(err.message) return end

    stmt:query({ 10 }, function(rows, err) ... end)
    stmt:exec({ 10 }, function(res, err) ... end) -- only if the prepared SQL accepts execution
    stmt:close(function() end)
end)
```

`PreparedStatement` methods:
- `stmt:query(params?, callback?)` / `stmt:query(callback?)`
- `stmt:exec(params?, callback?)` / `stmt:exec(callback?)`
- `stmt:close(callback?)`
- `stmt:is_closed()`
- `stmt:info()` — `params`, `columns`, `param_details`, `column_details`; details include `type`, `type_oid`, `type_schema`. `param_details` uses synthetic `name` `$1`, `$2`, ... plus `position`, because PostgreSQL does not expose user-defined parameter names; result-column details additionally include `table_oid`, `column_id`, `type_modifier`.

`params` are ordered `$1..$n` values. `query` returns `Task<rows>`; `exec` returns `Task<{ affected_rows = number }>`; `close` returns `Task<boolean>`. Calling `query` or `exec` on a closed handle returns an error. `close` on an already-closed handle returns `true`. Server-side prepared execution uses PostgreSQL `EXECUTE`; closing uses `DEALLOCATE`.

### `conn:query_prepared(sql, params?)`

Переиспользует cached prepared statement для этого соединения; если его нет, сначала prepare. Cache key — exact SQL string.

**Returns:** `Task<rows>`

```lua
db:query_prepared("SELECT * FROM players WHERE id = $1", { 10 }, function(rows, err)
    if err then return end
    PrintTable(rows)
end)
```

### `conn:exec_prepared(sql, params?)`

Переиспользует cached prepared statement для этого соединения; если его нет, сначала prepare. Cache key — exact SQL string.

**Returns:** `Task<{ affected_rows = number }>`

```lua
db:exec_prepared("UPDATE players SET name = $1 WHERE id = $2", { "NewName", 10 }, function(res)
    print(res.affected_rows)
end)
```

Prepared cache is discarded when the connection closes. General DDL/schema changes, `DISCARD ALL`, `DEALLOCATE`, and external schema changes are not proactively invalidated; call `db:clear_prepared()`, use a new connection, or use a fresh SQL key when required.

One safe recovery case is automatic: if `query_prepared` / `exec_prepared` fails with PostgreSQL `SQLSTATE 26000 invalid_sql_statement_name`, the cached `Statement` is removed, SQL is prepared again, and execution is retried **once**. PostgreSQL rejects execution before running the query when the prepared statement name does not exist. `prepare` returns a persistent `PreparedStatement` backed by the per-connection cache; server checks happen when the statement is created or executed.

### `conn:clear_prepared()`

Drops cached `Statement`s for this connection. The next `query_prepared` / `exec_prepared` / `prepare` re-prepares SQL on demand. Use after DDL/schema changes or explicit server-side `DEALLOCATE` / `DISCARD ALL`. Returns `true`.

```lua
db:batch("ALTER TABLE players ADD COLUMN age integer", function()
    db:clear_prepared()
end)
```

### `conn:simple_query(sql)`

Выполняет SQL через simple query protocol. Полезно для multi-statement запросов.

**Parameters:** `sql` (`string`)

**Returns:** `Task<table>` — массив сообщений `{ type = "row"|"command", ... }`

```lua
db:simple_query("SELECT 1 AS a; SELECT 2 AS b;", function(messages, err)
    if err then print(err.message) return end
    PrintTable(messages)
end)
```

### `conn:batch(sql)`

Выполняет набор SQL-команд (без параметров).

**Parameters:** `sql` (`string`)

**Returns:** `Task<bool>`

```lua
db:batch([[
    CREATE TABLE IF NOT EXISTS players (
        id bigserial PRIMARY KEY,
        steamid64 text UNIQUE NOT NULL,
        name text NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_players_steamid64 ON players(steamid64);
]], function(ok, err)
    if err then print(err.message) return end
    print("schema ok:", ok)
end)
```

### `conn:listen(channel)` / `conn:unlisten(channel?)`

Подписка/отписка от PostgreSQL NOTIFY-канала.

**Returns:** `Task<bool>`

```lua
db:listen("player_events", function(ok, err)
    if err then print(err.message) return end
    print("listening")
end)
```

```lua
db:unlisten("player_events", function(ok) end)
db:unlisten(nil, function(ok) end) -- UNLISTEN *
```

### `conn:poll_notifications()`

Забирает накопленные уведомления из очереди.

**Returns:** `table` (массив) или `nil, err`

```lua
local notes = db:poll_notifications()
for _, n in ipairs(notes) do
    print(n.channel, n.payload, n.process_id)
end
```

> Note: в текущей сборке очередь уведомлений не заполняется автоматически из connection loop (ограничение текущей интеграции с tokio-postgres connection). `listen/unlisten` работают как SQL-команды.

### `conn:begin()` / `conn:commit()` / `conn:rollback()`

Управление транзакцией.

**Returns:** `Task<bool>`

```lua
db:begin(function(_, err)
    if err then return end

    db:exec("UPDATE bank SET balance = balance - 100 WHERE id = $1", { 1 }, function(_, e1)
        if e1 then db:rollback() return end

        db:exec("UPDATE bank SET balance = balance + 100 WHERE id = $2", { 2 }, function(_, e2)
            if e2 then db:rollback() return end

            db:commit(function(_, e3)
                if e3 then print("commit failed:", e3.message) return end
                print("transfer ok")
            end)
        end)
    end)
end)
```

## GMod server examples

### Подключение при старте и простой репозиторий

```lua
-- lua/autorun/server/db.lua
require("postgres")

_G.DB = _G.DB or nil

local connstr = file.Read("pg_conn.txt", "DATA") -- host=... user=... password=... dbname=...
if not connstr or connstr == "" then
    ErrorNoHalt("[db] data/pg_conn.txt is empty\n")
    return
end

postgres.connect(connstr, { application_name = "gmod-darkrp", connect_timeout = 5 }, function(db, err)
    if err then
        ErrorNoHalt("[db] connect failed: " .. err.message .. "\n")
        return
    end

    DB = db
    print("[db] connected")

    db:batch([[
        CREATE TABLE IF NOT EXISTS player_data (
            steamid64 text PRIMARY KEY,
            name text NOT NULL,
            cash integer NOT NULL DEFAULT 0,
            updated_at timestamptz NOT NULL DEFAULT now()
        );
    ]], function(_, e2)
        if e2 then ErrorNoHalt("[db] schema: " .. e2.message .. "\n") end
    end)
end)
```

### Сохранение игрока

```lua
hook.Add("PlayerDisconnected", "db_save_player", function(ply)
    if not DB or DB:is_closed() then return end

    DB:exec([[
        INSERT INTO player_data (steamid64, name, cash, updated_at)
        VALUES ($1, $2, $3, now())
        ON CONFLICT (steamid64) DO UPDATE
        SET name = EXCLUDED.name,
            cash = EXCLUDED.cash,
            updated_at = now()
    ]], {
        ply:SteamID64(),
        ply:Nick(),
        ply:GetNWInt("cash", 0),
    }, function(_, err)
        if err then
            ErrorNoHalt("[db] save " .. ply:SteamID64() .. ": " .. err.message .. "\n")
        end
    end)
end)
```

### Загрузка игрока

```lua
hook.Add("PlayerInitialSpawn", "db_load_player", function(ply)
    if not DB or DB:is_closed() then return end

    DB:query_one("SELECT cash FROM player_data WHERE steamid64 = $1", { ply:SteamID64() }, function(row, err)
        if err then
            ErrorNoHalt("[db] load: " .. err.message .. "\n")
            return
        end

        if row then
            ply:SetNWInt("cash", row.cash or 0)
        else
            DB:exec("INSERT INTO player_data (steamid64, name) VALUES ($1, $2) ON CONFLICT DO NOTHING", {
                ply:SteamID64(),
                ply:Nick(),
            })
        end
    end)
end)
```

### Консольная команда для диагностики

```lua
concommand.Add("pg_ping", function(ply)
    if IsValid(ply) and not ply:IsSuperAdmin() then return end
    if not DB then print("DB is nil") return end

    DB:ping(function(ok, err)
        if err then print("ping error:", err.message) return end
        print("ping ok:", ok)
    end)
end)
```

### SAVEPOINT / NOTIFY / COPY

```lua
db:begin(function()
    db:exec("INSERT INTO logs(msg) VALUES ($1)", {"start"}, function()
        db:savepoint("sp1", function()
            db:exec("INSERT INTO logs(msg) VALUES ($1)", {"maybe"}, function(_, err)
                if err then
                    db:rollback_to("sp1", function() db:commit() end)
                else
                    db:release_savepoint("sp1", function() db:commit() end)
                end
            end)
        end)
    end)
end)

db:listen("events", function()
    timer.Create("pg_notify_poll", 1, 0, function()
        for _, n in ipairs(db:poll_notifications() or {}) do
            print("NOTIFY", n.channel, n.payload)
        end
    end)
end)

db:notify("events", util.TableToJSON({ kind = "ping" }))

db:copy_out("COPY (SELECT id,name FROM players) TO STDOUT WITH CSV HEADER", function(csv, err)
    if not err then file.Write("players.csv", csv) end
end)
```

## Types and parameters

### Lua -> PostgreSQL (параметры)

- `nil` / `postgres.NULL` -> SQL `NULL`
- `boolean` -> bool
- `number` (целое) -> integer (адаптируется к типу параметра, где возможно)
- `number` (дробное) -> float
- `string` -> text/string (или bytea/json в зависимости от типа параметра)
- `table` -> JSON (`json`/`jsonb` при соответствующем параметре)

```lua
db:exec("INSERT INTO events(kind, payload, meta) VALUES ($1, $2, $3)", {
    "join",
    "hello",
    { ip = "127.0.0.1", admin = false }, -- table -> JSON
})
```

### PostgreSQL -> Lua (результаты)

- `NULL` -> `nil`
- `bool` -> boolean
- `int2/int4/int8` -> number (integer)
- `float4/float8` -> number
- `text/varchar/...` -> string
- `json/jsonb` -> Lua table/значение
- `bytea` -> binary string (blob)
- `uuid/date/time/timestamp/timestamptz` -> string
- неизвестный тип -> string/fallback

## Limitations and safety

- **Привилегии:** модуль выполняется в процессе сервера и имеет доступ к сети от имени процесса. Используйте только доверенный серверный Lua-код.
- **Секреты:** не хардкодьте пароль в аддоны. Храните строку подключения в `garrysmod/data/` или вне gamedir с ограниченными правами.
- **SQL-инъекции:** всегда используйте параметры `$1..$n`.
- **TLS:** поддерживается `tls = "require"` (rustls). Режим `prefer` сейчас ведёт себя как `require`.
- **NOTIFY:** уведомления захватываются connection loop и доступны через `poll_notifications()` (в т.ч. для соединений из pool, т.к. пул переиспользует живые соединения).
- **Платформы:** целевые платформы — win/linux x86/x64. Сборка проверялась на уровне `cargo check`/`cargo test --lib`; для релиза собирайте под каждый target на соответствующем toolchain/CI.

## License

MIT (см. `LICENSE`).
