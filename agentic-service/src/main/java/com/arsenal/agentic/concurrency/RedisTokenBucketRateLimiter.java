package com.arsenal.agentic.concurrency;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * A token bucket shared by every replica. Its state lives in Redis and is updated atomically
 * by a Lua script.
 *
 * <p><b>Why it exists.</b> An in-process bucket limits each pod separately, so N pods admit N
 * times the intended rate. Under HPA scale-out, that is exactly when the model provider's
 * organization-wide rate limit gets hit.
 *
 * <p><b>Design points:</b>
 * <ul>
 *   <li><b>One clock.</b> The script reads Redis server time ({@code TIME}), never the pods'
 *       clocks, so clock skew between nodes cannot mint tokens. If a failover promotes a replica
 *       whose clock is slightly behind, the stored timestamp never moves backwards; refill pauses
 *       until the clock catches up. The error is conservative.</li>
 *   <li><b>Atomic.</b> Read, refill, take and write run as one script. Redis executes scripts
 *       serially, so two replicas can never take the same token.</li>
 *   <li><b>Millisecond resolution.</b> Redis's Lua formats numbers with 14 significant digits.
 *       A microsecond epoch has 16 digits and would be silently rounded on every write; a
 *       millisecond epoch (13 digits) round-trips exactly.</li>
 *   <li><b>Self-cleaning.</b> The hash expires after the time needed to refill completely. An
 *       idle bucket costs no memory, and a missing key simply means "full".</li>
 *   <li><b>Failure is not handled here.</b> Redis errors propagate as Spring
 *       {@code DataAccessException}s, and {@link FailoverRateLimiter} decides what to do.</li>
 * </ul>
 *
 * <p><b>Hot key.</b> Every admission in the fleet touches one key on one Redis primary. One
 * script call costs tens of microseconds, so a single key sustains thousands of admissions per
 * second. Beyond that, shard the bucket (k keys at {@code rate / k}, chosen at random) or lease
 * tokens to replicas in blocks.
 */
public final class RedisTokenBucketRateLimiter implements RateLimiter {

    /**
     * KEYS[1]: the bucket hash. ARGV[1]: permits per second. ARGV[2]: capacity (burst).
     * Returns 0 when a permit was taken, otherwise the milliseconds until one is available.
     */
    static final String SCRIPT = """
            local time = redis.call('TIME')
            local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
            local rate = tonumber(ARGV[1]) / 1000
            local capacity = tonumber(ARGV[2])
            local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
            local tokens = tonumber(state[1])
            local ts = tonumber(state[2])
            if tokens == nil or ts == nil then
              tokens = capacity
              ts = now
            end
            if now > ts then
              tokens = math.min(capacity, tokens + (now - ts) * rate)
              ts = now
            end
            local wait = 0
            if tokens >= 1 then
              tokens = tokens - 1
            else
              wait = math.ceil((1 - tokens) / rate)
            end
            redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(ts))
            redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate) + 1000)
            return wait
            """;

    private static final RedisScript<Long> TOKEN_BUCKET = RedisScript.of(SCRIPT, Long.class);

    private final StringRedisTemplate redis;
    private final List<String> keys;
    private final String permitsPerSecond;
    private final String capacity;
    private final LongSupplier nanoClock;
    private final TokenBucketRateLimiter.Sleeper sleeper;

    public RedisTokenBucketRateLimiter(StringRedisTemplate redis, String key, double permitsPerSecond, int burst) {
        this(redis, key, permitsPerSecond, burst, System::nanoTime,
                nanos -> Thread.sleep(Duration.ofNanos(nanos)));
    }

    RedisTokenBucketRateLimiter(StringRedisTemplate redis, String key, double permitsPerSecond, int burst,
            LongSupplier nanoClock, TokenBucketRateLimiter.Sleeper sleeper) {
        if (permitsPerSecond <= 0 || burst < 1) {
            throw new IllegalArgumentException("permitsPerSecond must be > 0 and burst >= 1");
        }
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
        this.redis = redis;
        this.keys = List.of(key);
        // Script arguments travel as strings; plain notation avoids "1.0E-4" surprises.
        this.permitsPerSecond = BigDecimal.valueOf(permitsPerSecond).stripTrailingZeros().toPlainString();
        this.capacity = Integer.toString(burst);
        this.nanoClock = nanoClock;
        this.sleeper = sleeper;
    }

    @Override
    public boolean tryAcquire(Duration timeout) throws InterruptedException {
        long deadline = nanoClock.getAsLong() + timeout.toNanos();
        while (true) {
            Long waitMillis = redis.execute(TOKEN_BUCKET, keys, permitsPerSecond, capacity);
            if (waitMillis == null) {
                throw new IllegalStateException("Rate limit script returned no result");
            }
            if (waitMillis <= 0) {
                return true;
            }
            long waitNanos = TimeUnit.MILLISECONDS.toNanos(waitMillis);
            if (nanoClock.getAsLong() + waitNanos > deadline) {
                return false;
            }
            // Wait without holding anything; another replica may take the token first, then we loop.
            sleeper.sleepNanos(waitNanos);
        }
    }
}
