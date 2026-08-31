package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.service.OrderPersistResult;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;

/**
 * Exists only when the loadtest profile is enabled. It provides a synchronous
 * persistence baseline using the same Redis admission rules as the Kafka path.
 */
@Profile("loadtest")
@Service
public class VoucherOrderLoadTestService {
    private static final DefaultRedisScript<Long> SYNC_SECKILL_SCRIPT = script("seckill_sync.lua");
    private static final DefaultRedisScript<Long> COMPENSATE_SCRIPT = script("seckill_compensate.lua");

    @Resource private StringRedisTemplate stringRedisTemplate;
    @Resource private RedisIdWorker redisIdWorker;
    @Resource private VoucherOrderTransactionalService transactionalService;

    public Result seckillSynchronously(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");
        Long result = stringRedisTemplate.execute(SYNC_SECKILL_SCRIPT, Collections.emptyList(),
                String.valueOf(voucherId), String.valueOf(userId));
        int code = result == null ? -1 : result.intValue();
        if (code != 0) {
            return Result.fail(code == 1 ? "库存不足" : code == 2 ? "不能重复下单" : "秒杀服务暂不可用");
        }
        com.hmdp.entity.VoucherOrder order = new com.hmdp.entity.VoucherOrder();
        order.setId(orderId);
        order.setUserId(userId);
        order.setVoucherId(voucherId);
        OrderPersistResult persistResult = transactionalService.createVoucherOrder(order);
        if (persistResult == OrderPersistResult.CREATED) return Result.ok(orderId);
        if (persistResult == OrderPersistResult.DB_OUT_OF_STOCK) {
            stringRedisTemplate.opsForValue().set("seckill:stock:" + voucherId, "0");
            return Result.fail("库存不足");
        }
        // Keep the benchmark baseline correct when the synchronous transaction cannot persist.
        stringRedisTemplate.execute(COMPENSATE_SCRIPT, Collections.emptyList(),
                String.valueOf(voucherId), String.valueOf(userId));
        return Result.fail(persistResult == OrderPersistResult.DUPLICATE ? "不能重复下单" : "订单创建失败");
    }

    private static DefaultRedisScript<Long> script(String name) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(name));
        script.setResultType(Long.class);
        return script;
    }
}
