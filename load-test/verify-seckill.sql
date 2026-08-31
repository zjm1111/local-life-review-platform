-- Run after each seckill scenario. Set the target voucher before executing.
SET @voucher_id = 2;

SELECT voucher_id, stock AS mysql_remaining_stock
FROM tb_seckill_voucher
WHERE voucher_id = @voucher_id;

SELECT COUNT(*) AS total_orders
FROM tb_voucher_order
WHERE voucher_id = @voucher_id;

SELECT user_id, voucher_id, COUNT(*) AS duplicate_count
FROM tb_voucher_order
WHERE voucher_id = @voucher_id
GROUP BY user_id, voucher_id
HAVING COUNT(*) > 1;

-- The query must return zero rows: no stock is negative and no user-voucher order is duplicated.
SELECT voucher_id, stock
FROM tb_seckill_voucher
WHERE voucher_id = @voucher_id AND stock < 0;
