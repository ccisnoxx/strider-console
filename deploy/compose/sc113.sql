-- 仅在本轮空的业务实例中使用。并存的 START 各有独立业务库，不虚构互斥键。
CREATE DATABASE catalog_unknown;
CREATE DATABASE catalog_switch;
CREATE DATABASE catalog_claim;
CREATE DATABASE catalog_pending;
CREATE TABLE catalog_unknown.products LIKE catalog.products;
CREATE TABLE catalog_switch.products LIKE catalog.products;
CREATE TABLE catalog_claim.products LIKE catalog.products;
CREATE TABLE catalog_pending.products LIKE catalog.products;
GRANT ALL ON catalog_unknown.* TO 'crawler'@'%';
GRANT ALL ON catalog_switch.* TO 'crawler'@'%';
GRANT ALL ON catalog_claim.* TO 'crawler'@'%';
GRANT ALL ON catalog_pending.* TO 'crawler'@'%';
CREATE DATABASE catalog_quota;
CREATE DATABASE catalog_conflict;
CREATE TABLE catalog_quota.products LIKE catalog.products;
CREATE TABLE catalog_conflict.products LIKE catalog.products;
GRANT ALL ON catalog_quota.* TO 'crawler'@'%';
GRANT ALL ON catalog_conflict.* TO 'crawler'@'%';
