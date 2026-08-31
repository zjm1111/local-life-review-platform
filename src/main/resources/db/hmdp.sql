-- Clean local demo database for hm-dianping
SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

DROP TABLE IF EXISTS tb_voucher_order;
DROP TABLE IF EXISTS tb_seckill_voucher;
DROP TABLE IF EXISTS tb_voucher;
DROP TABLE IF EXISTS tb_blog_comments;
DROP TABLE IF EXISTS tb_blog;
DROP TABLE IF EXISTS tb_follow;
DROP TABLE IF EXISTS tb_user_info;
DROP TABLE IF EXISTS tb_user;
DROP TABLE IF EXISTS tb_shop;
DROP TABLE IF EXISTS tb_shop_type;

CREATE TABLE tb_shop_type (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  name VARCHAR(32) NOT NULL,
  icon VARCHAR(255) NOT NULL DEFAULT '',
  sort INT NOT NULL DEFAULT 0,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_shop (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  name VARCHAR(128) NOT NULL,
  type_id BIGINT UNSIGNED NOT NULL,
  images VARCHAR(2048) NOT NULL DEFAULT '',
  area VARCHAR(64) NOT NULL DEFAULT '',
  address VARCHAR(255) NOT NULL DEFAULT '',
  x DOUBLE NULL,
  y DOUBLE NULL,
  avg_price BIGINT NOT NULL DEFAULT 0,
  sold INT NOT NULL DEFAULT 0,
  comments INT NOT NULL DEFAULT 0,
  score INT NOT NULL DEFAULT 0,
  open_hours VARCHAR(64) NOT NULL DEFAULT '',
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_type_id (type_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_user (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  phone VARCHAR(20) NOT NULL,
  password VARCHAR(128) NULL,
  nick_name VARCHAR(64) NOT NULL,
  icon VARCHAR(255) NOT NULL DEFAULT '',
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_phone (phone)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_user_info (
  user_id BIGINT UNSIGNED NOT NULL,
  city VARCHAR(64) NOT NULL DEFAULT '',
  introduce VARCHAR(512) NOT NULL DEFAULT '',
  fans INT NOT NULL DEFAULT 0,
  followee INT NOT NULL DEFAULT 0,
  gender TINYINT NOT NULL DEFAULT 0,
  birthday DATE NULL,
  credits INT NOT NULL DEFAULT 0,
  level TINYINT NOT NULL DEFAULT 0,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_follow (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  user_id BIGINT UNSIGNED NOT NULL,
  follow_user_id BIGINT UNSIGNED NOT NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_follow (user_id, follow_user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_blog (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  shop_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
  user_id BIGINT UNSIGNED NOT NULL,
  title VARCHAR(255) NOT NULL,
  images VARCHAR(2048) NOT NULL DEFAULT '',
  content VARCHAR(2048) NOT NULL,
  liked INT NOT NULL DEFAULT 0,
  comments INT NOT NULL DEFAULT 0,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_user_id (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_blog_comments (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  user_id BIGINT UNSIGNED NOT NULL,
  blog_id BIGINT UNSIGNED NOT NULL,
  parent_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
  answer_id BIGINT UNSIGNED NOT NULL DEFAULT 0,
  content VARCHAR(255) NOT NULL,
  liked INT NOT NULL DEFAULT 0,
  status TINYINT NOT NULL DEFAULT 0,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_blog_id (blog_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_voucher (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  shop_id BIGINT UNSIGNED NOT NULL,
  title VARCHAR(255) NOT NULL,
  sub_title VARCHAR(255) NOT NULL DEFAULT '',
  rules VARCHAR(1024) NOT NULL DEFAULT '',
  pay_value BIGINT NOT NULL DEFAULT 0,
  actual_value BIGINT NOT NULL DEFAULT 0,
  type INT NOT NULL DEFAULT 0,
  status INT NOT NULL DEFAULT 1,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_shop_id (shop_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_seckill_voucher (
  voucher_id BIGINT UNSIGNED NOT NULL,
  stock INT NOT NULL,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  begin_time DATETIME NOT NULL,
  end_time DATETIME NOT NULL,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE tb_voucher_order (
  id BIGINT UNSIGNED NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  voucher_id BIGINT UNSIGNED NOT NULL,
  pay_type INT NOT NULL DEFAULT 1,
  status INT NOT NULL DEFAULT 1,
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  pay_time DATETIME NULL,
  use_time DATETIME NULL,
  refund_time DATETIME NULL,
  update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_user_voucher (user_id, voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO tb_shop_type (id, name, icon, sort) VALUES
(1, 'Food', '/types/ms.png', 1),
(2, 'KTV', '/types/KTV.png', 2),
(3, 'Cafe', '/types/kafei.png', 3),
(4, 'Sports', '/types/jsyd.png', 4),
(5, 'Beauty', '/types/amzl.png', 5),
(6, 'Spa', '/types/spa.png', 6),
(7, 'Cinema', '/types/qzyl.png', 7),
(8, 'Bar', '/types/jiuba.png', 8);

INSERT INTO tb_shop (id, name, type_id, images, area, address, x, y, avg_price, sold, comments, score, open_hours) VALUES
(1, 'Demo Noodle House', 1, '/imgs/ms1.jpg', 'Downtown', '1 Demo Street', 120.1500, 30.2800, 35, 128, 56, 46, '10:00-22:00'),
(2, 'Demo Coffee', 3, '/imgs/kafei1.jpg', 'Downtown', '2 Demo Street', 120.1510, 30.2810, 28, 86, 32, 45, '08:00-21:00'),
(3, 'Demo Cinema', 7, '/imgs/qzyl1.jpg', 'Riverside', '3 Demo Street', 120.1520, 30.2820, 60, 210, 75, 48, '09:00-23:00'),
(4, 'Demo KTV', 2, '/imgs/KTV1.jpg', 'Riverside', '4 Demo Street', 120.1530, 30.2830, 120, 64, 18, 44, '12:00-02:00');

INSERT INTO tb_user (id, phone, password, nick_name, icon) VALUES
(1, '13800000001', NULL, 'Alice', '/imgs/icons/default-icon.png'),
(2, '13800000002', NULL, 'Bob', '/imgs/icons/default-icon.png');
INSERT INTO tb_user_info (user_id, city, introduce, fans, followee, gender, credits) VALUES
(1, 'Hangzhou', 'Local food explorer', 12, 1, 0, 100),
(2, 'Hangzhou', 'Coffee and travel', 8, 1, 1, 80);
INSERT INTO tb_follow (user_id, follow_user_id) VALUES (1, 2), (2, 1);
INSERT INTO tb_blog (id, shop_id, user_id, title, images, content, liked, comments) VALUES
(1, 1, 1, 'A great noodle lunch', '/imgs/blogs/blog1.jpg', 'A simple demo blog entry for the local project.', 12, 2),
(2, 2, 2, 'Coffee break', '/imgs/blogs/blog1.jpg', 'A simple demo blog entry for the local project.', 8, 1);
INSERT INTO tb_blog_comments (user_id, blog_id, content) VALUES (2, 1, 'Looks great!');
INSERT INTO tb_voucher (id, shop_id, title, sub_title, rules, pay_value, actual_value, type, status) VALUES
(1, 1, 'Demo meal voucher', 'Use on any noodle', 'Valid every day', 30, 20, 0, 1),
(2, 1, 'Demo flash sale', 'Limited stock', 'One per user', 10, 1, 1, 1);
INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) VALUES
(2, 100, '2020-01-01 00:00:00', '2030-01-01 00:00:00');

SET FOREIGN_KEY_CHECKS = 1;