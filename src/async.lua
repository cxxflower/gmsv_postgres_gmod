local M = ...

local function pack(...)
    return { n = select("#", ...), ... }
end

local transaction_depths = setmetatable({}, { __mode = "k" })
local savepoint_id = 0

local function next_savepoint_name()
    savepoint_id = savepoint_id + 1
    return "postgres_transaction_" .. tostring(savepoint_id)
end

-- Run `fn` in a coroutine. `...` are passed to `fn`.
function M.async(fn, ...)
    assert(type(fn) == "function", "async expects a function")

    local co = coroutine.create(fn)
    local args = pack(...)
    local ok, err = coroutine.resume(co, unpack(args, 1, args.n))
    if not ok then
        error(err, 0)
    end

    return co
end

-- `fn` receives one callback; invoke it with the async result. `await` returns
-- exactly the callback arguments. This module's async operations use (value, err).
function M.await(fn)
    assert(type(fn) == "function", "await expects a function")

    local co = assert(coroutine.running(), "await must run in a coroutine")
    local called = false
    local sync_results = nil
    local sync_results_ready = false

    fn(function(...)
        if called then return end
        called = true

        if coroutine.status(co) == "running" then
            sync_results = pack(...)
            sync_results_ready = true
        else
            local ok, err = coroutine.resume(co, ...)
            if not ok then
                error(err, 0)
            end
        end
    end)

    if sync_results_ready then
        return unpack(sync_results, 1, sync_results.n)
    end

    return coroutine.yield()
end

-- Run `fn(db)` inside BEGIN / COMMIT. `fn` may return `nil, err` or throw;
-- async `(nil, err)` results must be checked by `fn`. Returns `nil, err` on
-- failure. If rollback itself fails, it is returned as the third value.
function M.transaction(db, fn)
    assert(db ~= nil, "transaction expects a connection")
    assert(type(fn) == "function", "transaction expects a function")
    assert(coroutine.running(), "transaction must run inside async")

    local depth = transaction_depths[db] or 0
    local nested = depth > 0
    local savepoint = nested and next_savepoint_name() or nil

    local _, begin_err
    if nested then
        _, begin_err = M.await(function(cb) return db:savepoint(savepoint, cb) end)
    else
        _, begin_err = M.await(function(cb) return db:begin(cb) end)
    end
    if begin_err then return nil, begin_err end

    local function rollback()
        if nested then
            local _, rollback_err = M.await(function(cb) return db:rollback_to(savepoint, cb) end)
            local _, release_err = M.await(function(cb) return db:release_savepoint(savepoint, cb) end)
            return rollback_err or release_err
        end

        local _, rollback_err = M.await(function(cb) return db:rollback(cb) end)
        return rollback_err
    end

    local function commit(results)
        if nested then
            local _, commit_err = M.await(function(cb) return db:release_savepoint(savepoint, cb) end)
            if commit_err then
                local rollback_err = rollback()
                return nil, commit_err, rollback_err
            end

            return unpack(results, 1, results.n)
        end

        local _, commit_err = M.await(function(cb) return db:commit(cb) end)
        if commit_err then
            local rollback_err = rollback()
            return nil, commit_err, rollback_err
        end

        return unpack(results, 1, results.n)
    end

    transaction_depths[db] = depth + 1
    local results
    local ok, err = pcall(function()
        results = pack(fn(db))
    end)
    transaction_depths[db] = depth > 0 and depth or nil

    if ok and results ~= nil then
        if results.n >= 1 and results[1] == nil and results[2] ~= nil then
            ok = false
            err = results[2]
        end
    end

    if not ok then
        local rollback_err = rollback()
        return nil, err, rollback_err
    end

    results = results or { n = 0 }
    return commit(results)
end
