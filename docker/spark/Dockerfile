FROM apache/spark:4.0.1-python3

COPY --from=hive-client /opt/hive/lib/ /opt/spark/hive-client/
ADD --checksum=sha256:834207b759159ceb7e367df9c0fe5998bbb547fdcdc5269dfeeba2c6803559b6 --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-avro_2.13/4.0.1/spark-avro_2.13-4.0.1.jar /opt/spark/jars/spark-avro_2.13-4.0.1.jar
