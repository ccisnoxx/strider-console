-- 同一实例的第二套独立商品表；两份部署共享计算配额，不争用目标表。
CREATE DATABASE catalog_next;
GRANT ALL ON catalog_next.* TO 'crawler'@'%';
CREATE TABLE catalog_next.products LIKE catalog.products;
