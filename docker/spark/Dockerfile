
FROM apache/spark:4.0.1-python3

# Install Python dependencies required by Spark MLlib
USER root

RUN python3 -m pip install --no-cache-dir \
    numpy==1.26.4 \
    scipy==1.13.1

# Restore the non-root Spark user
USER spark

# Hive client libraries
COPY --from=hive-client /opt/hive/lib/ /opt/spark/hive-client/

# Spark Avro connector
ADD --checksum=sha256:834207b759159ceb7e367df9c0fe5998bbb547fdcdc5269dfeeba2c6803559b6 --chmod=0644 https://repo.maven.apache.org/maven2/org/apache/spark/spark-avro_2.13/4.0.1/spark-avro_2.13-4.0.1.jar /opt/spark/jars/spark-avro_2.13-4.0.1.jar
