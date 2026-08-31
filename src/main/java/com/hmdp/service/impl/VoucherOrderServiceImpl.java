package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.config.SeckillProperties;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.metrics.SeckillMetrics;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Arrays;
import java.util.Collections;

/** Redis Lua admission. Kafka delivery is handled by {@link VoucherOrderOutboxDispatcher}. */
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {
    private static final DefaultRedisScript<Long> SECKILL_SCRIPT = script("seckill.lua");
    private static final DefaultRedisScript<Long> RATE_LIMIT_SCRIPT = script("rate-limit.lua");

    @Resource private RedisIdWorker redisIdWorker;
    @Resource private StringRedisTemplate stringRedisTemplate;
    @Resource private SeckillProperties seckillProperties;
    @Resource private SeckillMetrics seckillMetrics;

    private static DefaultRedisScript<Long> script(String name) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(name));
        script.setResultType(Long.class);
        return script;
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        SeckillProperties.RateLimit rate = seckillProperties.getRateLimit();
        Long limited = stringRedisTemplate.execute(RATE_LIMIT_SCRIPT,
                Arrays.asList("rate:seckill:user:" + userId, "rate:seckill:voucher:" + voucherId),
                String.valueOf(rate.getUserCapacity()), String.valueOf(rate.getUserRefillPerSecond()),
                String.valueOf(rate.getVoucherCapacity()), String.valueOf(rate.getVoucherRefillPerSecond()),
                String.valueOf(rate.getKeyTtlSeconds()));
        if (limited == null || limited != 0) {
            seckillMetrics.rejected(limited != null && limited == 1 ? "user_rate_limit" : "voucher_rate_limit");
            return Result.fail("请求过于频繁，请稍后再试");
        }
        long orderId = redisIdWorker.nextId("order");
        Long result = stringRedisTemplate.execute(SECKILL_SCRIPT, Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId));
        int code = result == null ? -1 : result.intValue();
        if (code != 0) {
            seckillMetrics.rejected(code == 1 ? "stock" : "duplicate");
            return Result.fail(code == 1 ? "库存不足" : code == 2 ? "不能重复下单" : "秒杀服务暂不可用");
        }
        return Result.ok(orderId);
    }
}
