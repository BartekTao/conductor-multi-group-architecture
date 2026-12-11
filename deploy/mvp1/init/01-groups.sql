-- MVP-1 local dev only: one MariaDB instance, one database + account per
-- Conductor group. Passwords equal database names for local testing;
-- change for real use.
CREATE DATABASE IF NOT EXISTS conductor_group_a;
CREATE DATABASE IF NOT EXISTS conductor_group_b;
CREATE USER IF NOT EXISTS 'conductor_group_a'@'localhost' IDENTIFIED BY 'conductor_group_a';
CREATE USER IF NOT EXISTS 'conductor_group_b'@'localhost' IDENTIFIED BY 'conductor_group_b';
GRANT ALL PRIVILEGES ON conductor_group_a.* TO 'conductor_group_a'@'localhost';
GRANT ALL PRIVILEGES ON conductor_group_b.* TO 'conductor_group_b'@'localhost';
FLUSH PRIVILEGES;
