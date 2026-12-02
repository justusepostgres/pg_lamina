# syntax=docker/dockerfile:1
ARG PG_MAJOR=17
ARG BASE_IMAGE=ghcr.io/cloudnative-pg/postgresql:17.12-202611300810-standard-bookworm@sha256:c9b09756f0d36b1a38a4dc7b88ad2cd2b368790461dcace4000f6770ec2b07bb

FROM rust:1.99.1-bookworm AS build
ARG PG_MAJOR=17
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl clang libclang-dev pkg-config libssl-dev python3 \
    && curl -fsSL https://www.postgresql.org/media/keys/ACCC4CF8.asc -o /usr/share/keyrings/postgresql.asc \
    && echo 'deb [signed-by=/usr/share/keyrings/postgresql.asc] https://apt.postgresql.org/pub/repos/apt bookworm-pgdg main' > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update && apt-get install -y --no-install-recommends "postgresql-${PG_MAJOR}" "postgresql-server-dev-${PG_MAJOR}" \
    && rm -rf /var/lib/apt/lists/*
ENV PGRX_PG_CONFIG_PATH=/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config PG_BIN=/usr/lib/postgresql/${PG_MAJOR}/bin PG_MAJOR=${PG_MAJOR}
WORKDIR /work
COPY . .
RUN cargo fmt --all -- --check && cargo build --release --locked --no-default-features --features "pg${PG_MAJOR}" -j 2 && bash scripts/install-local.sh
RUN mkdir -p .local && chown -R postgres:postgres /work
USER postgres
RUN bash ci/test.sh
USER root
RUN mkdir -p /extension && cp target/release/libpg_lamina.so /extension/pg_lamina.so \
    && cp pg_lamina.control sql/pg_lamina--*.sql /extension/

FROM ${BASE_IMAGE}
ARG PG_MAJOR=17
ARG REVISION
ARG VERSION
LABEL org.opencontainers.image.source="https://github.com/justusepostgres/pg_lamina" \
      org.opencontainers.image.revision="$REVISION" \
      org.opencontainers.image.version="$VERSION"
COPY --from=build /extension/pg_lamina.so /usr/lib/postgresql/${PG_MAJOR}/lib/pg_lamina.so
COPY --from=build /extension/pg_lamina.control /extension/pg_lamina--*.sql /usr/share/postgresql/${PG_MAJOR}/extension/
USER 26
