FROM apache/hadoop:3.4.2

USER root
RUN install -d -o hadoop /var/lib/hadoop/namenode /var/lib/hadoop/datanode
COPY --chmod=0644 core-site.xml hdfs-site.xml /opt/hadoop/etc/hadoop/
USER hadoop

ENTRYPOINT []
