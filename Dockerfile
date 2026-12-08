FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p tide-cli

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* && useradd --system --uid 10001 tide
COPY --from=build /src/target/release/tide /usr/local/bin/tide
USER tide
EXPOSE 8080 9100 9101 9102 9103
ENTRYPOINT ["tide"]
