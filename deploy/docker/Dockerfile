# syntax=docker/dockerfile:1
#
# Standard multi-stage image for environments that can pull base images.
# On offline hosts use scripts/container-smoke.sh, which imports a minimal
# rootfs instead of building from rust:1-bookworm.

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p mq-namesrv -p mq-broker

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/mq-namesrv /app/mq-namesrv
COPY --from=build /src/target/release/mq-broker /app/mq-broker
WORKDIR /app
# Override the command to run the broker instead:
#   docker run --network host image /app/mq-broker --listen 127.0.0.1:10911 ...
ENTRYPOINT ["/app/mq-namesrv"]
