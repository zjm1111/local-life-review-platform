package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.service.impl.VoucherOrderLoadTestService;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Load-test-only baseline endpoint. It is absent from normal application profiles. */
@Profile("loadtest")
@RestController
@RequestMapping("/voucher-order/benchmark")
public class VoucherOrderLoadTestController {
    private final VoucherOrderLoadTestService loadTestService;

    public VoucherOrderLoadTestController(VoucherOrderLoadTestService loadTestService) {
        this.loadTestService = loadTestService;
    }

    @PostMapping("/sync-seckill/{id}")
    public Result seckillSynchronously(@PathVariable("id") Long voucherId) {
        return loadTestService.seckillSynchronously(voucherId);
    }
}
