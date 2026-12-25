# Max Cloud Bots - multi-stage build, static musl binary on a minimal runtime image.
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
COPY web ./web
RUN cargo build --release && strip target/release/max_cloud_bots || cargo build --release

FROM alpine:3.20
RUN apk add --no-cache ca-certificates curl
WORKDIR /app
COPY --from=build /src/target/release/max_cloud_bots /app/max_cloud_bots
ENV PORT=7800
EXPOSE 7800
# Coordinator (default): dashboard /, phone/browser join /join, health /health.
# Set MCB_MODE=worker and MCB_COORDINATOR=https://<coordinator> to run a cloud replica worker.
ENV MCB_MODE=coordinator
ENV MCB_RESERVE_GIB=0.5
CMD ["sh", "-c", "if [ \"$MCB_MODE\" = worker ]; then exec /app/max_cloud_bots worker --coordinator \"$MCB_COORDINATOR\" --reserve-gib \"$MCB_RESERVE_GIB\" --name \"${MCB_NAME:-cloud-replica}\" --kind cloud; else exec /app/max_cloud_bots coordinator --port \"$PORT\" --reserve-gib \"$MCB_RESERVE_GIB\" ${MCB_AUTOPILOT:+--autopilot}; fi"]
