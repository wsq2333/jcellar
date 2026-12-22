-- A group occupies one Redis hash slot. Complete all fallible reads and
-- business checks before the first write; script errors do not roll back.
local leader, members, snapshot, receipt = unpack(KEYS)
local op, id, term = ARGV[1], ARGV[2], ARGV[3]
local function now_ms()
    local t = redis.call('TIME')
    return t[1] * 1000 + math.floor(t[2] / 1000)
end
if op == 'init' and redis.call('exists', leader, members, snapshot) == 0 then
    local since = string.format('%.0f', now_ms())
    redis.call('hset', leader, 'id', id, 'term', '1', 'seq', '1', 'since', since)
    redis.call('hset', members, '', '1')
    redis.call('set', snapshot, ARGV[4])
    return {'ok', '1', since}
end

local owner = redis.call('hmget', leader, 'id', 'term', 'seq', 'since')
if not owner[1] then
    if redis.call('exists', leader, members, snapshot) == 0 then return {'absent'} end
    return {'corrupt'}
end
if not owner[2] or not owner[3] or not owner[4] or redis.call('hget', members, '') ~= '1' then return {'corrupt'} end
if op == 'observe' then return {'ok', unpack(owner)} end
if op == 'init' then
    if owner[1] ~= id then return {'fenced'} end
    return {'ok', owner[2], owner[4]}
end
if op == 'takeover' then
    if owner[1] ~= ARGV[4] or owner[2] ~= term or owner[3] ~= ARGV[5] then return {'retry'} end
    if redis.call('type', snapshot).ok ~= 'string' then return {'corrupt'} end
    local since = string.format('%.0f', now_ms())
    redis.call('hset', leader, 'id', id, 'term', ARGV[6], 'seq', '1', 'since', since)
    return {'ok', ARGV[6], since}
end
if owner[1] ~= id or owner[2] ~= term then return {'fenced'} end
if op == 'tick' then
    if owner[3] ~= ARGV[4] then return {'retry'} end
    redis.call('hset', leader, 'seq', ARGV[5])
    return {'ok'}
end
if op == 'renew' then
    if (redis.call('hget', members, ARGV[4]) or '') ~= ARGV[5] then return {'retry'} end
    if ARGV[6] ~= '' then
        local stamp = string.format('%.0f', now_ms())
        redis.call('hset', members, ARGV[4], '1\n' .. stamp .. '\n' .. ARGV[6])
    end
    return {'ok'}
end
-- deadline, window, digest, node, old member, old snapshot, decision,
-- replacement member, preserved renewal time, new snapshot, result, expireAfter,
-- optional pre-FaultDomain digest (read compatibility only).
local now = now_ms()
local ttl = tonumber(ARGV[4]) - now
if ttl <= 0 or ttl > tonumber(ARGV[5]) then return {'expired'} end
local stored = redis.call('get', receipt)
local prefix = '1\n' .. ARGV[6] .. '\n'
if stored then
    if string.sub(stored, 1, 2) ~= '1\n' then return {'corrupt'} end
    local actual = string.sub(stored, 1, #prefix)
    if actual ~= prefix then
        if not ARGV[16] or ARGV[16] == '' or actual ~= ('1\n' .. ARGV[16] .. '\n') then
            return {'conflict'}
        end
    end
    return {'ok', string.sub(stored, #prefix + 1)}
end
local current = redis.call('get', snapshot)
if not current then return {'corrupt'} end
if current ~= ARGV[9] or (redis.call('hget', members, ARGV[7]) or '') ~= ARGV[8] then return {'retry'} end
if ARGV[10] ~= 'ok' then return {ARGV[10]} end
if now < tonumber(ARGV[15]) then return {'conflict'} end
if ARGV[11] ~= '' then
    local stamp = ARGV[12]
    if stamp == '' then stamp = string.format('%.0f', now) end
    redis.call('hset', members, ARGV[7], '1\n' .. stamp .. '\n' .. ARGV[11])
end
if ARGV[13] ~= '' then redis.call('set', snapshot, ARGV[13]) end
redis.call('set', receipt, prefix .. ARGV[14], 'PX', ttl)
return {'ok', ARGV[14]}
