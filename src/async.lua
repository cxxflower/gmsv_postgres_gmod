local M = ...

local function pack(...)
    return { n = select("#", ...), ... }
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
