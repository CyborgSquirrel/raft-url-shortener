FROM ubuntu:22.04 AS base

RUN apt-get update && apt-get install -y libasan6 iproute2
WORKDIR cbdp

FROM base AS builder

RUN apt-get install -y g++ protobuf-compiler
RUN protoc --version # hopefully 3+

FROM base AS node

COPY target/node .
CMD ip addr && ./node
