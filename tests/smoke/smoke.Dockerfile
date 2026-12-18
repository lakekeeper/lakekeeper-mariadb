FROM rust:1.95-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates cmake libclang-dev libpq-dev pkg-config perl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
ENV CARGO_HTTP_MULTIPLEXING=false CARGO_NET_RETRY=10 SQLX_OFFLINE=true \
    CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=4
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo/ .cargo/
COPY crates/ crates/
RUN cargo build --locked -p lakekeeper-bin --features storage-mariadb

FROM gcr.io/distroless/cc-debian13:nonroot AS lakekeeper
COPY --from=build /app/target/debug/lakekeeper /home/nonroot/lakekeeper
ENTRYPOINT ["/home/nonroot/lakekeeper"]

FROM python:3.12.12-slim-trixie AS smoke
WORKDIR /smoke
COPY tests/smoke/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tests/smoke/smoke.py .
ENTRYPOINT ["python", "-u", "/smoke/smoke.py"]
