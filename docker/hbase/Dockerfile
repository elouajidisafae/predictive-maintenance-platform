FROM scratch AS archive
ADD https://archive.apache.org/dist/hbase/2.6.4/hbase-2.6.4-hadoop3-bin.tar.gz /hbase.tar.gz

FROM eclipse-temurin:17-jre-jammy
RUN --mount=from=archive,source=/hbase.tar.gz,target=/tmp/hbase.tar.gz \
    echo 'eb3af96419b8e10fb5a74c291e7e689b9dfc8b988f92018ba8a7f10939118d8497aa9d966af92806600491394da5c1e3206903f1ebb8f0547ed7d712333570c0  /tmp/hbase.tar.gz' | sha512sum -c - \
    && mkdir -p /opt/hbase \
    && tar -xzf /tmp/hbase.tar.gz -C /opt/hbase --strip-components=1 --wildcards '*/bin/*' '*/conf/*' '*/lib/*'

ENV PATH="/opt/hbase/bin:${PATH}" HBASE_MANAGES_ZK=false HBASE_HEAPSIZE=512
COPY --chmod=0644 hbase-site.xml /opt/hbase/conf/
COPY --chmod=0755 start.sh /usr/local/bin/start-hbase
CMD ["start-hbase"]
