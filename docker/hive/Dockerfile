FROM apache/hive:4.0.1

ADD --checksum=sha256:2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7 --chmod=0644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar /opt/hive/lib/postgresql-42.7.8.jar
COPY --chmod=0644 hdfs/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY --chmod=0644 hive/hive-site.xml /opt/hive/conf/hive-site.xml

ENTRYPOINT []
