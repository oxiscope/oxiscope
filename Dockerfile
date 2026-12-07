FROM rust:1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY xtask ./xtask
RUN cargo build --release --locked -p oxiscope

FROM debian:bookworm-slim
LABEL org.opencontainers.image.source="https://github.com/oxiscope/oxiscope" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 oxiscope && useradd --uid 10001 --gid 10001 --no-create-home oxiscope \
    && mkdir /data && chown 10001:10001 /data
COPY --from=build /src/target/release/oxiscope /usr/local/bin/oxiscope
COPY --from=build /src/target/release/oxi /usr/local/bin/oxi
USER 10001:10001
ENV OXISCOPE_DATA_DIR=/data OXISCOPE_HOST=0.0.0.0 PORT=8080
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["oxiscope", "healthcheck"]
ENTRYPOINT ["oxiscope"]
CMD ["serve"]
