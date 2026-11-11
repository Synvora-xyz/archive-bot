# Synvora archive bot: a small static image, running as a non-root user.
#
#   docker build -t synvora-archive-bot .
#   docker run -d --name synvora-archive --restart unless-stopped \
#     -e SYNVORA_BOT_TOKEN=Bot.… -v synvora-archive:/data synvora-archive-bot

FROM rust:1.98.1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked && strip target/release/synvora-archive-bot \
    && mkdir -p /out/data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/synvora-archive-bot /usr/local/bin/synvora-archive-bot
# Owned by the image's user, so a new Docker volume on /data is writable.
COPY --from=build --chown=65532:65532 /out/data /data
ENV ARCHIVE_DIR=/data
VOLUME ["/data"]
USER nonroot
ENTRYPOINT ["/usr/local/bin/synvora-archive-bot"]
