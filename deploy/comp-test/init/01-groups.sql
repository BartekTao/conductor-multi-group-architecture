-- MVP-4 local dev only: one MariaDB instance, one database + account
-- per Conductor group, plus the coordinator database with its own
-- least-privilege account (only coordinator.*). Passwords equal
-- account names for local testing; change for real use.
CREATE DATABASE IF NOT EXISTS conductor_group_a;
CREATE DATABASE IF NOT EXISTS conductor_group_b;
CREATE DATABASE IF NOT EXISTS conductor_group_c;
CREATE DATABASE IF NOT EXISTS coordinator;
CREATE USER IF NOT EXISTS 'conductor_group_a'@'localhost' IDENTIFIED BY 'conductor_group_a';
CREATE USER IF NOT EXISTS 'conductor_group_b'@'localhost' IDENTIFIED BY 'conductor_group_b';
CREATE USER IF NOT EXISTS 'conductor_group_c'@'localhost' IDENTIFIED BY 'conductor_group_c';
CREATE USER IF NOT EXISTS 'coordinator'@'localhost' IDENTIFIED BY 'coordinator';
GRANT ALL PRIVILEGES ON conductor_group_a.* TO 'conductor_group_a'@'localhost';
GRANT ALL PRIVILEGES ON conductor_group_b.* TO 'conductor_group_b'@'localhost';
GRANT ALL PRIVILEGES ON conductor_group_c.* TO 'conductor_group_c'@'localhost';
GRANT ALL PRIVILEGES ON coordinator.* TO 'coordinator'@'localhost';
FLUSH PRIVILEGES;

-- Coordinator shared state (also created IF NOT EXISTS by the
-- Coordinator itself on startup; kept here as the canonical schema).
USE coordinator;
CREATE TABLE IF NOT EXISTS workflow_route (
  workflow_id VARCHAR(64) PRIMARY KEY,
  group_name  VARCHAR(64) NOT NULL,
  created_at  DATETIME(3) NOT NULL,
  expires_at  DATETIME(3) NULL,
  KEY idx_expires (expires_at)
);
CREATE TABLE IF NOT EXISTS idempotency_key (
  idem_key    VARCHAR(191) PRIMARY KEY,
  digest      CHAR(64) NOT NULL DEFAULT '',
  state       VARCHAR(16) NOT NULL DEFAULT 'created',
  workflow_id VARCHAR(64) NULL,
  group_name  VARCHAR(64) NULL,
  created_at  DATETIME(3) NOT NULL,
  expires_at  DATETIME(3) NOT NULL,
  KEY idx_expires (expires_at)
);
CREATE TABLE IF NOT EXISTS group_state (
  group_name VARCHAR(64) PRIMARY KEY,
  state      VARCHAR(16) NOT NULL,
  updated_at DATETIME(3) NOT NULL
);
