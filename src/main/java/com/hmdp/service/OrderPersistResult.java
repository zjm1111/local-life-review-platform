package com.hmdp.service;

/** Database outcome for a Stream voucher-order message. */
public enum OrderPersistResult {
    CREATED,
    DUPLICATE,
    DB_OUT_OF_STOCK,
    RETRYABLE_FAILURE
}
