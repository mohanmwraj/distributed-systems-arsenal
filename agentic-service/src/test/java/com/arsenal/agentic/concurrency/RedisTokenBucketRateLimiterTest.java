package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The client side of the Redis bucket: argument encoding and the wait loop. The Lua script
 * itself runs against real Redis in {@code RedisTokenBucketRateLimiterIT}.
 */
class RedisTokenBucketRateLimiterTest {

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final AtomicLong clock = new AtomicLong();

    @SuppressWarnings("unchecked")
    private void scriptReturns(Long first, Long... rest) {
        when(redis.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn(first, (Object[]) rest);
    }

    private RedisTokenBucketRateLimiter limiter(double rate, int burst) {
        return new RedisTokenBucketRateLimiter(redis, "bucket", rate, burst, clock::get, clock::addAndGet);
    }

    @Test
    @SuppressWarnings("unchecked")
    void passesTheKeyAndPlainNumbersToTheScript() throws InterruptedException {
        scriptReturns(0L);

        assertThat(limiter(0.0001, 3).tryAcquire(Duration.ZERO)).isTrue();

        verify(redis).execute(any(RedisScript.class), eq(List.of("bucket")), eq("0.0001"), eq("3"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void waitsTheTimeTheScriptReportsThenRetries() throws InterruptedException {
        scriptReturns(40L, 0L);

        assertThat(limiter(25, 1).tryAcquire(Duration.ofMillis(100))).isTrue();

        assertThat(clock.get()).isEqualTo(Duration.ofMillis(40).toNanos());
        verify(redis, times(2)).execute(any(RedisScript.class), anyList(), any(), any());
    }

    @Test
    void givesUpWithoutSleepingWhenTheWaitExceedsTheTimeout() throws InterruptedException {
        scriptReturns(500L);

        assertThat(limiter(2, 1).tryAcquire(Duration.ofMillis(100))).isFalse();
        assertThat(clock.get()).as("no sleep when the deadline can't be met").isZero();
    }

    @Test
    void rejectsNonsenseConfiguration() {
        assertThatThrownBy(() -> limiter(0, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> limiter(1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RedisTokenBucketRateLimiter(redis, " ", 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
