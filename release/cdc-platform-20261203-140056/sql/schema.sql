CREATE DATABASE IF NOT EXISTS cdc_platform DEFAULT CHARACTER SET utf8mb4;
USE cdc_platform;
CREATE TABLE IF NOT EXISTS data_source (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(128) NOT NULL,
  type VARCHAR(32) NOT NULL DEFAULT 'MYSQL',
  host VARCHAR(255) NOT NULL,
  port INT NOT NULL,
  database_name VARCHAR(128),
  username VARCHAR(128) NOT NULL,
  password_ciphertext VARCHAR(512) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS iceberg_config (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(128) NOT NULL DEFAULT '默认连接',
  region VARCHAR(64) NOT NULL DEFAULT 'cn-east-1',
  hive_metastore_uri VARCHAR(512) NOT NULL,
  warehouse VARCHAR(512) NOT NULL,
  kodo_endpoint VARCHAR(512) NOT NULL,
  kodo_access_key VARCHAR(512) NOT NULL,
  kodo_secret_key VARCHAR(512) NOT NULL,
  path_style_access BOOLEAN NOT NULL DEFAULT TRUE,
  use_ssl BOOLEAN NOT NULL DEFAULT FALSE,
  default_database VARCHAR(128) NOT NULL DEFAULT 'ods',
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
INSERT INTO iceberg_config(id,name,region,hive_metastore_uri,warehouse,kodo_endpoint,kodo_access_key,kodo_secret_key,path_style_access,use_ssl,default_database)
SELECT 1,'默认连接','cn-east-1','thrift://127.0.0.1:9083','s3a://your-kodo-bucket/iceberg','https://s3.<region>.qiniucs.com','replace-me','replace-me',TRUE,FALSE,'ods'
WHERE NOT EXISTS (SELECT 1 FROM iceberg_config WHERE id=1);
CREATE TABLE IF NOT EXISTS sync_task (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  name VARCHAR(128) NOT NULL,
  source_id BIGINT NOT NULL,
  iceberg_config_id BIGINT NULL,
  source_database VARCHAR(128) NOT NULL,
  source_schema VARCHAR(64) NULL DEFAULT 'public',
  source_table VARCHAR(128) NOT NULL,
  target_database VARCHAR(128) NOT NULL,
  target_table VARCHAR(128) NOT NULL,
  primary_keys VARCHAR(512) NOT NULL,
  startup_mode VARCHAR(32) NOT NULL DEFAULT 'initial',
  mysql_server_id INT NOT NULL DEFAULT 5400,
  checkpoint_interval_ms INT NOT NULL DEFAULT 30000,
  parallelism INT NOT NULL DEFAULT 1,
  sql_script LONGTEXT,
  status VARCHAR(32) NOT NULL DEFAULT 'DRAFT',
  flink_job_id VARCHAR(128),
  deployment_mode VARCHAR(32) NOT NULL DEFAULT 'session',
  yarn_application_id VARCHAR(128),
  submitted_at TIMESTAMP NULL,
  submit_attempt_id VARCHAR(64),
  recovery_revision BIGINT NOT NULL DEFAULT 0,
  recovery_source VARCHAR(32) NULL,
  recovery_path TEXT NULL,
  recovery_job_id VARCHAR(32) NULL,
  flink_job_reference VARCHAR(128),
  yarn_application_name VARCHAR(191),
  submit_unknown_at TIMESTAMP NULL,
  submit_reconciled_at TIMESTAMP NULL,
  last_error TEXT,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  CONSTRAINT uk_sync_task_submit_attempt UNIQUE (submit_attempt_id),
  CONSTRAINT fk_task_source FOREIGN KEY (source_id) REFERENCES data_source(id),
  CONSTRAINT fk_task_iceberg_config FOREIGN KEY (iceberg_config_id) REFERENCES iceberg_config(id)
);
