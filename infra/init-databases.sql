-- One database and one user per service, so no service can read another's tables.
CREATE USER order_service PASSWORD 'dev-only';
CREATE USER inventory_service PASSWORD 'dev-only';
CREATE USER notification_service PASSWORD 'dev-only';
CREATE DATABASE order_db OWNER order_service;
CREATE DATABASE inventory_db OWNER inventory_service;
CREATE DATABASE notification_db OWNER notification_service;
REVOKE CONNECT ON DATABASE order_db, inventory_db, notification_db FROM PUBLIC;
