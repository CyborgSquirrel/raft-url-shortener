FROM ubuntu:22.04 AS base

RUN apt-get update && apt-get install -y libasan6 libprotobuf23
WORKDIR cbdp

# ====================

FROM base AS builder

RUN apt-get install -y g++ protobuf-compiler bear
RUN protoc --version # hopefully 3+

# ====================

FROM base AS service

RUN apt-get update && apt-get install -y iproute2 iputils-ping netcat

# ====================

FROM service AS node

COPY target/node .
COPY log_file.txt /data/log_file.txt
COPY helper_urls.txt /data/helper_urls.txt
RUN mkdir -p /data
CMD sleep 0.1 && ip addr && nc -zv "$DISCOVERY_IP" "$TCP_PING_PORT" && sleep 1 && ./node && sleep infinity

# ====================

FROM service AS helper

COPY target/helper .
COPY helper_urls.txt .
CMD sleep 4 && ip addr && ./helper && sleep infinity

# ====================

FROM service AS discovery

COPY target/discovery .
CMD { nc -lk 0.0.0.0 "$TCP_PING_PORT" & } && ip addr && ./discovery && sleep infinity
