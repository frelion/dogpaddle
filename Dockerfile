FROM postgres:18-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    curl \
    libclang-dev \
    libpq-dev \
    pkg-config \
    postgresql-server-dev-18 \
 && rm -rf /var/lib/apt/lists/*

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
    | sh -s -- -y --default-toolchain stable --profile minimal \
 && cargo install --locked cargo-pgrx --version 0.20.1 \
 && cargo pgrx init --pg18=/usr/bin/pg_config

WORKDIR /src
COPY Cargo.toml Cargo.lock clippy.toml ./
COPY crates ./crates

RUN cargo pgrx install --release --pg-config /usr/bin/pg_config \
 && cp crates/pgext/sql/dogpaddle--*--*.sql "$(/usr/bin/pg_config --sharedir)/extension/"

FROM postgres:18-bookworm

LABEL org.opencontainers.image.source="https://github.com/frelion/dogpaddle" \
      org.opencontainers.image.description="DBSP-powered incremental materialized views for PostgreSQL 18"

COPY --from=builder /usr/lib/postgresql/18/lib/dogpaddle.so /usr/lib/postgresql/18/lib/
COPY --from=builder /usr/share/postgresql/18/extension/dogpaddle* /usr/share/postgresql/18/extension/

CMD ["postgres", "-c", "shared_preload_libraries=dogpaddle", "-c", "wal_level=logical"]
