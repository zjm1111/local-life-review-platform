package com.hmdp.service.impl;

class VoucherOrderProcessingException extends RuntimeException {
    private final boolean compensate;

    VoucherOrderProcessingException(String message, boolean compensate, Throwable cause) {
        super(message, cause);
        this.compensate = compensate;
    }

    boolean shouldCompensate() { return compensate; }
}
