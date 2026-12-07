FROM debian:bookworm-slim AS ui
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    ARCH="${TARGETARCH:-$(dpkg --print-architecture)}"; \
    case "$ARCH" in \
      amd64) NSH_ARCHIVE="nsh-linux-x86_64.tar.gz"; NSH_SHA="fe6790b05448eae72c31638d998022c11053e5eeca8d01f3a846088e8d266f8c" ;; \
      arm64) NSH_ARCHIVE="nsh-linux-arm64.tar.gz"; NSH_SHA="29f26339e41945a3b968b934db8cdfec41eb263d0f4a0d19e406423fcbe59160" ;; \
      *) echo "Unsupported TARGETARCH: $ARCH" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://github.com/longbridge/nsh/releases/download/v0.8.0/${NSH_ARCHIVE}" -o /tmp/nsh.tar.gz; \
    echo "${NSH_SHA}  /tmp/nsh.tar.gz" | sha256sum -c -; \
    mkdir -p /opt/nsh; \
    tar -xzf /tmp/nsh.tar.gz --strip-components=1 -C /opt/nsh; \
    rm -f /tmp/nsh.tar.gz; \
    /opt/nsh/bin/nsh component add web
COPY apps/oxiscope-app /ui-src
RUN /opt/nsh/bin/nsh package --target web -o /out /ui-src && \
    grep -m1 '"version"' /ui-src/nsh.json | sed -E 's/.*"version"[[:space:]]*:[[:space:]]*"([^"]+)".*/{"version":"\1"}/' > /out/Oxiscope/version.json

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
COPY --from=ui /out/Oxiscope /usr/share/oxiscope/ui
USER 10001:10001
ENV OXISCOPE_DATA_DIR=/data OXISCOPE_HOST=0.0.0.0 PORT=8080 OXISCOPE_UI_DIR=/usr/share/oxiscope/ui
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["oxiscope", "healthcheck"]
ENTRYPOINT ["oxiscope"]
CMD ["serve"]
