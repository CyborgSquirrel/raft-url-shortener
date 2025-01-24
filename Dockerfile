FROM ubuntu:22.04 AS base

RUN apt-get update && apt-get install -y libasan6 iproute2 iputils-ping
WORKDIR cbdp

# ====================

FROM base AS builder

RUN apt-get install -y g++ protobuf-compiler
RUN protoc --version # hopefully 3+

# ====================

FROM base AS service

RUN apt-get update && apt-get install -y iproute2 iputils-ping

# ====================

FROM service AS node

COPY target/node .
CMD ip addr && ping -c 1 discovery && ./node && sleep infinity

# ====================

FROM service AS discovery

COPY target/discovery .
CMD ip addr && ./discovery && sleep infinity
