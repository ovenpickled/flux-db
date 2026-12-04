FROM debian:bookworm-slim AS builder
RUN apt-get update && apt-get install -y --no-install-recommends g++ make && rm -rf /var/lib/apt/lists/*
ARG VERSION=dev
WORKDIR /app
COPY . .
RUN make clean && make server client VERSION=${VERSION}

FROM debian:bookworm-slim
# run as an unprivileged user; /data is the only writable location
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin fluxdb \
 && mkdir -p /data && chown fluxdb:fluxdb /data
WORKDIR /app
COPY --from=builder /app/server /app/client ./
USER fluxdb
# the write-ahead log lives in /data/wal.log: mount a volume here to keep data
ENV FLUX_DATA_DIR=/data
VOLUME /data
# 1234: Flux protocol, 9100: /metrics /healthz /readyz (plain HTTP)
EXPOSE 1234 9100
CMD ["./server"]
