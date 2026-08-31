package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.OrderPersistResult;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.interceptor.TransactionAspectSupport;

import javax.annotation.Resource;
import java.util.concurrent.TimeUnit;

/** Persists an asynchronously created voucher order in one database transaction. */
@Slf4j
@Service
public class VoucherOrderTransactionalService {
    @Resource private ISeckillVoucherService seckillVoucherService;
    @Resource private VoucherOrderMapper voucherOrderMapper;
    @Resource private RedissonClient redissonClient;

    @Transactional
    public OrderPersistResult createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        Long voucherId = voucherOrder.getVoucherId();
        // The business invariant is one order per user and voucher. Locking only by user
        // would unnecessarily serialize that user's orders for different vouchers.
        RLock lock = redissonClient.getLock("lock:order:" + userId + ":" + voucherId);
        boolean locked;
        try {
            locked = lock.tryLock(0, 30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return OrderPersistResult.RETRYABLE_FAILURE;
        }
        if (!locked) return OrderPersistResult.RETRYABLE_FAILURE;
        try {
            if (voucherOrderMapper.selectById(voucherOrder.getId()) != null) return OrderPersistResult.DUPLICATE;
            Integer count = voucherOrderMapper.selectCount(new QueryWrapper<VoucherOrder>()
                    .eq("user_id", userId).eq("voucher_id", voucherId));
            if (count != null && count > 0) return OrderPersistResult.DUPLICATE;
            boolean stockDeducted = seckillVoucherService.update().setSql("stock = stock - 1")
                    .eq("voucher_id", voucherId).gt("stock", 0).update();
            if (!stockDeducted) {
                log.warn("Voucher {} has no remaining database stock", voucherId);
                return OrderPersistResult.DB_OUT_OF_STOCK;
            }
            try {
                voucherOrderMapper.insert(voucherOrder);
                return OrderPersistResult.CREATED;
            } catch (DuplicateKeyException e) {
                // The stock update has already happened in this transaction. Do not turn a
                // unique-key race into a committed stock decrement.
                TransactionAspectSupport.currentTransactionStatus().setRollbackOnly();
                return OrderPersistResult.DUPLICATE;
            }
        } finally {
            lock.unlock();
        }
    }
}
