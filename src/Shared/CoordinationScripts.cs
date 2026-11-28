namespace HostLoom.Internal;

internal static class CoordinationScripts
{
    internal const string CacheRead = """
        local value = redis.call('GET', KEYS[1])
        if not value then return false end
        return {value, redis.call('PTTL', KEYS[1])}
        """;

    internal const string CacheRefresh = """
        local remaining = nil
        if ARGV[4] == '1' then
            local now = redis.call('TIME')
            remaining = tonumber(ARGV[3]) - (tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000))
        end
        local value = redis.call('GET', KEYS[1])
        if not value then
            if remaining ~= nil and remaining <= 0 then return 3 end
            return 1
        end
        if remaining ~= nil and remaining <= 0 then return 3 end
        if value ~= ARGV[1] then return 2 end
        local ttl = tonumber(ARGV[2])
        if remaining ~= nil and remaining < ttl then ttl = remaining end
        if ttl <= 0 then return 3 end
        if redis.call('PEXPIRE', KEYS[1], ttl) ~= 1 then return 1 end
        return 0
        """;

    internal const string CacheWrite = """
        if ARGV[3] == 'NX' and redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
        for i = 2, #KEYS do
            local kind = redis.call('TYPE', KEYS[i]).ok
            if kind ~= 'none' and kind ~= 'set' then
                return redis.error_reply('WRONGTYPE tag index must be a set')
            end
        end
        for i = 2, #KEYS do
            redis.call('SADD', KEYS[i], KEYS[1])
            local ttl = redis.call('PTTL', KEYS[i])
            if ttl < tonumber(ARGV[2]) then redis.call('PEXPIRE', KEYS[i], ARGV[2]) end
        end
        redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
        return 1
        """;

    internal const string RemoveTagMembers = """
        for i = 2, #KEYS do
            redis.call('UNLINK', KEYS[i])
            redis.call('SREM', KEYS[1], KEYS[i])
        end
        return #KEYS - 1
        """;

    internal const string LockRelease = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        else
            return 0
        end
        """;

    internal const string LockExtend = """
        if redis.call('GET', KEYS[1]) == ARGV[1] then
            return redis.call('PEXPIRE', KEYS[1], ARGV[2])
        else
            return 0
        end
        """;

    internal const string AcquirePermits = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill = tonumber(ARGV[2])
        local period = tonumber(ARGV[3])
        local permits = tonumber(ARGV[4])
        local time = redis.call('TIME')
        local now = time[1] * 1000 + math.floor(time[2] / 1000)
        local tokens = capacity
        local last = now
        local raw = redis.call('GET', key)
        if raw then
            local separator = string.find(raw, ':', 1, true)
            tokens = math.min(capacity, tonumber(string.sub(raw, 1, separator - 1)))
            last = tonumber(string.sub(raw, separator + 1))
            if last > now then last = now end
        end
        local elapsedPeriods = math.floor((now - last) / period)
        if elapsedPeriods > 0 then
            local periodsToFull = math.ceil((capacity - tokens) / refill)
            if elapsedPeriods >= periodsToFull then
                tokens = capacity
            else
                tokens = tokens + elapsedPeriods * refill
            end
            last = last + elapsedPeriods * period
        end
        local acquired = 0
        local retry = 0
        if tokens >= permits then
            tokens = tokens - permits
            acquired = 1
        else
            local periodsNeeded = math.ceil((permits - tokens) / refill)
            local nextPeriod = period - (now - last)
            if nextPeriod < 1 then nextPeriod = 1 end
            retry = (periodsNeeded - 1) * period + nextPeriod
        end
        local periodsUntilFull = math.ceil((capacity - tokens) / refill)
        local ttl = period + periodsUntilFull * period
        redis.call('SET', key, tostring(tokens) .. ':' .. tostring(last), 'PX', ttl)
        return { acquired, retry, tokens }
        """;
}
