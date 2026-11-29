FROM apache/hadoop:3.3.6

USER root
RUN mkdir -p /tmp/hadoop-hadoop/dfs/name /tmp/hadoop-hadoop/dfs/data && \
    chown -R hadoop:users /tmp/hadoop-hadoop

USER hadoop
WORKDIR /opt/hadoop