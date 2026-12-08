-- garrysmod/lua/autorun/server/postgres_example.lua
require("postgres")

print("[postgres] version:", util.TableToJSON(postgres.version()))

postgres.connect("host=127.0.0.1 port=5432 user=gmod password=secret dbname=gmod", function(db, err)
    if err then
        print("[postgres] connect error:", err.message)
        return
    end

    print("[postgres] connected, conn id:", db:id())

    db:query("SELECT now() AS now, $1::text AS hello", { "world" }, function(rows, err2)
        if err2 then
            print("[postgres] query error:", err2.message)
            return
        end
        PrintTable(rows)
        db:close()
    end)
end)
