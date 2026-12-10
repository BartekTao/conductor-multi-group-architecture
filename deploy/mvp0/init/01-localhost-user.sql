-- Local dev only: allow conductor_group_a via Unix socket (localhost).
-- Password matches MARIADB_PASSWORD default in run.sh; change for real use.
CREATE USER IF NOT EXISTS 'conductor_group_a'@'localhost' IDENTIFIED BY 'conductor_group_a';
GRANT ALL PRIVILEGES ON conductor_group_a.* TO 'conductor_group_a'@'localhost';
FLUSH PRIVILEGES;
