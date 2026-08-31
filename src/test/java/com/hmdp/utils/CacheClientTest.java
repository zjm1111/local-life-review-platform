package com.hmdp.utils;

import cn.hutool.json.JSONUtil;
import com.hmdp.config.CacheProperties;
import com.hmdp.entity.Shop;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CacheClientTest {
    @Mock private StringRedisTemplate redis;
    @Mock private ValueOperations<String, String> values;

    @Test
    void cachedNullDoesNotFallThroughToDatabase() {
        when(redis.opsForValue()).thenReturn(values);
        when(values.get(CACHE_SHOP_KEY + 99L)).thenReturn("");
        CacheClient client = client();
        AtomicInteger databaseCalls = new AtomicInteger();

        Shop shop = client.queryWithLogicalExpireAndPassThrough(CACHE_SHOP_KEY, 99L, Shop.class,
                id -> { databaseCalls.incrementAndGet(); return new Shop(); }, 30L, TimeUnit.MINUTES);

        assertEquals(null, shop);
        assertEquals(0, databaseCalls.get());
    }

    @Test
    void logicalExpirationReturnsStaleValueAndSchedulesSingleRefresh() throws Exception {
        when(redis.opsForValue()).thenReturn(values);
        Shop stale = new Shop();
        stale.setId(1L);
        RedisData expired = new RedisData();
        expired.setData(stale);
        expired.setExpireTime(LocalDateTime.now().minusSeconds(1));
        when(values.get(CACHE_SHOP_KEY + 1L)).thenReturn(JSONUtil.toJsonStr(expired));
        when(values.setIfAbsent(anyString(), anyString(), anyLong(), eq(TimeUnit.SECONDS))).thenReturn(true);
        CacheClient client = client();
        AtomicInteger databaseCalls = new AtomicInteger();

        Shop result = client.queryWithLogicalExpireAndPassThrough(CACHE_SHOP_KEY, 1L, Shop.class,
                id -> { databaseCalls.incrementAndGet(); Shop fresh = new Shop(); fresh.setId(1L); return fresh; },
                30L, TimeUnit.MINUTES);

        assertEquals(1L, result.getId());
        waitFor(() -> databaseCalls.get() == 1);
        assertEquals(1, databaseCalls.get());
    }

    @Test
    void logicalExpirationAddsConfiguredShopJitter() {
        when(redis.opsForValue()).thenReturn(values);
        CacheClient client = client();
        Shop shop = new Shop();
        LocalDateTime before = LocalDateTime.now();

        client.setWithLogicalExpire(CACHE_SHOP_KEY + 1L, shop, 30L, TimeUnit.MINUTES);

        ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
        verify(values).set(eq(CACHE_SHOP_KEY + 1L), json.capture());
        RedisData written = JSONUtil.toBean(json.getValue(), RedisData.class);
        long seconds = java.time.Duration.between(before, written.getExpireTime()).getSeconds();
        // JSON time serialization is second-granular, so the current second can be truncated.
        assertTrue(seconds >= TimeUnit.MINUTES.toSeconds(30) - 1);
        assertTrue(seconds <= TimeUnit.MINUTES.toSeconds(35) + 1);
    }

    private CacheClient client() {
        CacheProperties properties = new CacheProperties();
        properties.setNullTtlMinutes(2);
        properties.setShopTtlJitterMinutes(5);
        properties.setLockTtlSeconds(10);
        return new CacheClient(redis, properties);
    }

    private void waitFor(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 1000;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "asynchronous cache rebuild did not run");
    }
}
