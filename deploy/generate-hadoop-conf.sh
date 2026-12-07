#!/usr/bin/env bash
set -euo pipefail
mkdir -p /opt/hadoop/etc/hadoop
cat > /opt/hadoop/etc/hadoop/core-site.xml <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.s3a.endpoint</name><value>${KODO_ENDPOINT}</value></property>
  <property><name>fs.s3a.access.key</name><value>${KODO_ACCESS_KEY}</value></property>
  <property><name>fs.s3a.secret.key</name><value>${KODO_SECRET_KEY}</value></property>
  <property><name>fs.s3a.path.style.access</name><value>${KODO_PATH_STYLE_ACCESS:-true}</value></property>
  <property><name>fs.s3a.connection.ssl.enabled</name><value>${KODO_USE_SSL:-false}</value></property>
  <property><name>fs.s3a.aws.credentials.provider</name><value>org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider</value></property>
  <property><name>fs.s3a.impl</name><value>org.apache.hadoop.fs.s3a.S3AFileSystem</value></property>
</configuration>
XML
cp /opt/hadoop/etc/hadoop/core-site.xml /opt/hive/conf/core-site.xml
exec "$@"
