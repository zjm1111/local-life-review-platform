package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.config.CacheProperties;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_KEY;
import static com.hmdp.utils.RedisConstants.LOCK_SHOP_KEY;

@Component
public class CacheClient {
    private static final ExecutorService CACHE_REBUILD_EXECUTOR = Executors.newFixedThreadPool(10);
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>();
    static {
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }

    private final StringRedisTemplate stringRedisTemplate;
    private final CacheProperties cacheProperties;

    public CacheClient(StringRedisTemplate stringRedisTemplate, CacheProperties cacheProperties) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.cacheProperties = cacheProperties;
    }

    public void set(String key, Object value, Long time, TimeUnit unit) {
        long ttl = time;
        if (key.startsWith(CACHE_SHOP_KEY) && unit == TimeUnit.MINUTES && cacheProperties.getShopTtlJitterMinutes() > 0) {
            ttl += ThreadLocalRandom.current().nextLong(cacheProperties.getShopTtlJitterMinutes() + 1);
        }
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value), ttl, unit);
    }

    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        RedisData redisData = new RedisData();
        redisData.setData(value);
        long ttl = time;
        if (key.startsWith(CACHE_SHOP_KEY) && unit == TimeUnit.MINUTES && cacheProperties.getShopTtlJitterMinutes() > 0) {
            ttl += ThreadLocalRandom.current().nextLong(cacheProperties.getShopTtlJitterMinutes() + 1);
        }
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(ttl)));
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData));
    }

    public <R, ID> R queryWithPassThrough(String keyPrefix, ID id, Class<R> type,
                                           Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) return JSONUtil.toBean(json, type);
        if (json != null) return null;
        R value = dbFallback.apply(id);
        if (value == null) {
            stringRedisTemplate.opsForValue().set(key, "", cacheProperties.getNullTtlMinutes(), TimeUnit.MINUTES);
            return null;
        }
        set(key, value, time, unit);
        return value;
    }

    public <R, ID> R queryWithLogicalExpire(String keyPrefix, ID id, Class<R> type,
                                             Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isBlank(json)) return null;
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        R value = JSONUtil.toBean((JSONObject) redisData.getData(), type);
        if (redisData.getExpireTime().isAfter(LocalDateTime.now())) return value;

        String lockKey = LOCK_SHOP_KEY + id;
        String owner = UUID.randomUUID().toString();
        if (tryLock(lockKey, owner)) {
            CACHE_REBUILD_EXECUTOR.submit(() -> {
                try {
                    R fresh = dbFallback.apply(id);
                    if (fresh != null) setWithLogicalExpire(key, fresh, time, unit);
                } finally {
                    unlock(lockKey, owner);
                }
            });
        }
        return value;
    }

    /**
     * Logical-expiration cache with cold-cache protection. A miss is rebuilt under a mutex;
     * an expired value is served immediately while a single background task refreshes it.
     */
    public <R, ID> R queryWithLogicalExpireAndPassThrough(String keyPrefix, ID id, Class<R> type,
                                                           Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isBlank(json)) {
            if (json != null) return null;
            String lockKey = LOCK_SHOP_KEY + id;
            String owner = UUID.randomUUID().toString();
            if (!tryLock(lockKey, owner)) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for logical cache rebuild", e);
                }
                return queryWithLogicalExpireAndPassThrough(keyPrefix, id, type, dbFallback, time, unit);
            }
            try {
                json = stringRedisTemplate.opsForValue().get(key);
                if (StrUtil.isNotBlank(json)) return readLogicalValue(json, type);
                if (json != null) return null;
                R value = dbFallback.apply(id);
                if (value == null) {
                    stringRedisTemplate.opsForValue().set(key, "", cacheProperties.getNullTtlMinutes(), TimeUnit.MINUTES);
                    return null;
                }
                setWithLogicalExpire(key, value, time, unit);
                return value;
            } finally {
                unlock(lockKey, owner);
            }
        }
        return queryWithLogicalExpire(keyPrefix, id, type, dbFallback, time, unit);
    }

    private <R> R readLogicalValue(String json, Class<R> type) {
        RedisData redisData = JSONUtil.toBean(json, RedisData.class);
        return JSONUtil.toBean((JSONObject) redisData.getData(), type);
    }

    public <R, ID> R queryWithMutex(String keyPrefix, ID id, Class<R> type,
                                    Function<ID, R> dbFallback, Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) return JSONUtil.toBean(json, type);
        if (json != null) return null;

        String lockKey = LOCK_SHOP_KEY + id;
        String owner = UUID.randomUUID().toString();
        if (!tryLock(lockKey, owner)) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for cache rebuild", e);
            }
            return queryWithMutex(keyPrefix, id, type, dbFallback, time, unit);
        }
        try {
            // Double check after becoming lock owner, avoiding a second DB query.
            json = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(json)) return JSONUtil.toBean(json, type);
            if (json != null) return null;
            R value = dbFallback.apply(id);
            if (value == null) {
                stringRedisTemplate.opsForValue().set(key, "", cacheProperties.getNullTtlMinutes(), TimeUnit.MINUTES);
                return null;
            }
            set(key, value, time, unit);
            return value;
        } finally {
            unlock(lockKey, owner);
        }
    }

    private boolean tryLock(String key, String owner) {
        Boolean locked = stringRedisTemplate.opsForValue().setIfAbsent(
                key, owner, cacheProperties.getLockTtlSeconds(), TimeUnit.SECONDS);
        return BooleanUtil.isTrue(locked);
    }

    private void unlock(String key, String owner) {
        stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(key), owner);
    }
}
