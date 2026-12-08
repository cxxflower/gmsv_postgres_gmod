# gmsv_postgres

Серверный бинарный модуль Garry's Mod (`gmsv`) для работы с PostgreSQL из Lua.

- Язык/стек: Rust + [gmod-rs](https://github.com/WilliamVenner/gmod-rs) + [tokio-postgres](https://crates.io/crates/tokio-postgres).
- Асинхронный I/O: запросы выполняются в фоне (Tokio runtime), Lua-поток не блокируется.
- API в стиле неблокирующих задач: методы возвращают `Task`, результат можно получить через callback или `task:poll()`.

> Аналог по идее: [MySQLOO](https://github.com/FredyH/MySQLOO) (MySQL), но для PostgreSQL и на Rust.

## Установка

1. Соберите модуль под нужную платформу.
2. Положите файл в `garrysmod/lua/bin/`.
3. Загрузите в Lua: `require("postgres")`.

| Платформа | Цель | Файл сборки | Имя в `garrysmod/lua/bin/` |
|---|---|---|---|
| Linux x64 | `x86_64-unknown-linux-gnu` | `libgmsv_postgres.so` | `gmsv_postgres_linux64.dll` |
| Linux x86 | `i686-unknown-linux-gnu` | `libgmsv_postgres.so` | `gmsv_postgres_linux.dll` |

## Сборка

```bash
cargo build --release --target x86_64-unknown-linux-gnu
cargo build --release --target i686-unknown-linux-gnu
```

Требования: Rust nightly (gmod-rs), target toolchain.

## Модель работы

- Любая операция (`connect`, `query`, `exec`, ...) возвращает `Task`.
- Можно передать callback последним аргументом: `callback(result, err)`.
- Без callback опрашивайте `task:poll()` в `Think`/таймере.
- Ошибка — таблица: `{ code, class, message, db_code?, detail?, hint?, table?, column?, constraint? }`.

```lua
require("postgres")

local t = postgres.connect("host=127.0.0.1 user=gmod password=secret dbname=gmod")

hook.Add("Think", "pg_connect", function()
    local status, value = t:poll()
    if status == "pending" then return end
    hook.Remove("Think", "pg_connect")

    if status == "ok" then
        local db = value
        print("connected:", db:id())
    else
        PrintTable(value)
    end
end)
```

## Lua API

### Глобальный `postgres`

- `postgres.version()` -> `{ module, driver }`
- `postgres.connect(connstr, opts?) -> Task<Connection>`
  - `connstr`: строка подключения PostgreSQL (`host=... port=... user=... password=... dbname=...` или URI).
  - `opts` (опционально): `host`, `port`, `user`, `password`, `dbname`, `application_name`, `connect_timeout` (секунды), `tls`/`ssl` (`disable`|`require`).
  - callback: `function(conn, err)`
- `postgres.NULL` — sentinel для SQL NULL в параметрах.
- `postgres.quote_ident(name)` -> string
- `postgres.quote_literal(value)` -> string

### `Connection`

- `conn:id()` -> number
- `conn:is_closed()` -> boolean
- `conn:close()` -> boolean
- `conn:ping()` -> `Task<bool>`
- `conn:query(sql, params?, opts?) -> Task<rows | {columns, rows}>`
  - `opts`: `as_arrays = bool`, `columns = bool`
- `conn:query_one(sql, params?) -> Task<row|nil>`
- `conn:exec(sql, params?) -> Task<{ affected_rows = n }>`
- `conn:prepare(sql) -> Task<{ params, columns }>`
- `conn:query_prepared(sql, params?) -> Task<rows>`
- `conn:exec_prepared(sql, params?) -> Task<{ affected_rows = n }>`
- `conn:simple_query(sql) -> Task<messages>` (simple protocol, полезно для multi-statement)
- `conn:batch(sql) -> Task<bool>` (multi-statement без параметров)
- `conn:listen(channel)` / `conn:unlisten(channel?)` -> `Task<bool>`
- `conn:poll_notifications()` -> `Array<{channel,payload,process_id}>` (очередь уведомлений; в текущей сборке очередь не заполняется автоматически из-за ограничения драйвера connection-loop)
- `conn:begin()` / `conn:commit()` / `conn:rollback()` -> `Task<bool>`

`params` — массив Lua-таблица: `{ 123, "text", true, postgres.NULL }` (плейсхолдеры `$1`, `$2`, ...).

`rows` — массив таблиц `{ column = value, ... }` (или массив массивов при `as_arrays=true`).

### `Task`

- `task:poll()` -> `"pending"` | `"ok", result` | `"error", err` | `"cancelled", err` | `"gone", nil`
- `task:cancel()` -> boolean
- `task:is_done()` -> boolean
- `task:progress()` -> array
- `task:id()` -> number

## Примеры

```lua
require("postgres")

postgres.connect("host=127.0.0.1 port=5432 user=gmod password=secret dbname=gmod", function(db, err)
    if err then PrintTable(err) return end

    db:query("SELECT id, name FROM players WHERE id = $1", { 42 }, function(rows, err2)
        if err2 then PrintTable(err2) return end
        PrintTable(rows)
    end)

    db:exec("INSERT INTO players(name, score) VALUES ($1, $2)", { "Alice", 100 }, function(res, err3)
        if err3 then PrintTable(err3) return end
        print("affected:", res.affected_rows)
    end)
end)
```

```lua
-- Транзакция
db:begin(function(_, err)
    if err then return end
    db:exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", { 100, 1 }, function(_, e1)
        if e1 then db:rollback() return end
        db:exec("UPDATE accounts SET balance = balance + $1 WHERE id = $2", { 100, 2 }, function(_, e2)
            if e2 then db:rollback() return end
            db:commit(function(_, e3)
                if e3 then print("commit failed", e3.message) end
            end)
        end)
    end)
end)
```

## Ограничения

- Только серверная сторона GMod (`gmsv`).
- TLS поддерживается через `rustls` (`tls = "require"`). Режим `prefer` сейчас ведёт себя как `require`.
- Маппинг SQL-типов покрывает основные типы (bool/int/float/text/json/jsonb/bytea/uuid/date/time/timestamp); неизвестные типы возвращаются строкой/fallback.
- Параметры передаются как массив Lua (`$1..$n`). Для SQL NULL используйте `postgres.NULL`. Таблицы Lua в параметрах кодируются как JSON.

## Лицензия

MIT
