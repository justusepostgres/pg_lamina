# syntax=docker/dockerfile:1
FROM rust:1.99.1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl clang libclang-dev pkg-config libssl-dev python3 \
    && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/keyrings/postgresql.asc \
    && echo 'deb [signed-by=/usr/share/keyrings/postgresql.asc] https://apt.postgresql.org/pub/repos/apt bookworm-pgdg main' > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update && apt-get install -y --no-install-recommends postgresql-17 postgresql-server-dev-17 \
    && rm -rf /var/lib/apt/lists/*
ENV PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/17/bin/pg_config PG_BIN=/usr/lib/postgresql/17/bin
WORKDIR /work
COPY . .
RUN cargo fmt --all -- --check && cargo build --release --locked -j 2 && bash scripts/install-local.sh
RUN mkdir -p .local && chown -R postgres:postgres /work
USER postgres
RUN bash ci/test.sh
USER root
RUN mkdir -p /extension && cp target/release/libpg_lamina.so /extension/pg_lamina.so \
    && cp pg_lamina.control sql/pg_lamina--*.sql /extension/

FROM ghcr.io/cloudnative-pg/postgresql:17.11-202610260819-standard-bookworm@sha256:7fa62ca10aa0b5537b198d82954c919509f31dc8c7b09c4815fad86a556967ee
ARG REVISION
ARG VERSION
LABEL org.opencontainers.image.source="https://github.com/justusepostgres/pg_lamina" \
      org.opencontainers.image.revision="$REVISION" \
      org.opencontainers.image.version="$VERSION"
COPY --from=build /extension/pg_lamina.so /usr/lib/postgresql/17/lib/pg_lamina.so
COPY --from=build /extension/pg_lamina.control /extension/pg_lamina--*.sql /usr/share/postgresql/17/extension/
USER 26
