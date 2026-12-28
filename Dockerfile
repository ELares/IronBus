# SPDX-License-Identifier: MIT OR Apache-2.0
#
# IronBus distroless container image (#104, parent #17).
#
# The runtime stage is `gcr.io/distroless/static`, which provides exactly what a static musl binary
# needs and nothing else: CA certificates (for a future TLS uplink, #107), tzdata, /etc/passwd with a
# `nonroot` user, and NO shell, package manager, or libc. We run as the non-root `nonroot` user.
#
# A `FROM scratch` variant is RESERVED, not used: scratch carries no CA certs, no tzdata, and no
# passwd entry, so a binary that does TLS or non-root execution would silently break on it. We
# default to distroless to avoid that footgun (see docs/DISTRIBUTION.md); scratch is only viable once
# there is provably no TLS or tz dependency.
#
# TWO DIRECTORIES FOR VOLUMES: /var/lib/ironbus has the messages, and /etc/ironbus the file with the
# users. Both belong to the user that the broker runs as (uid 65532), and so does a new volume that is
# mounted there. How to start it (docs/DISTRIBUTION.md says more):
#
#   printf %s '<password>' | docker run --rm -i -v ironbus-config:/etc/ironbus ghcr.io/elares/ironbus \
#     passwd --auth-config /etc/ironbus/users.toml --user app --scopes publish,subscribe
#   docker run -d --name ironbus -p 127.0.0.1:7777:7777 \
#     -v ironbus-data:/var/lib/ironbus -v ironbus-config:/etc/ironbus ghcr.io/elares/ironbus \
#     serve --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire
#
# Build (multi-stage, a static musl binary like the one that the release ships):
#   docker build -t ironbus:dev .
#
# Or build from a release artifact without recompiling (CI path; see .github/workflows/release.yml):
#   docker build --build-arg IRONBUS_BIN=dist/ironbus-linux-amd64 \
#     -f Dockerfile.release .

ARG RUST_VERSION=1.78

# ---- build stage: the static musl binary -------------------------------------------------------
FROM rust:${RUST_VERSION}-slim AS build
WORKDIR /src
COPY . .
# --locked uses the committed Cargo.lock; the release profile (size-optimized, panic=abort, stripped)
# comes from the workspace Cargo.toml. The musl target is fully static (no PT_INTERP, no NEEDED libs).
# It is the one for the processor that this stage runs on, which is also the one of the image.
RUN set -eu; \
    target="$(rustc -vV | sed -n 's/^host: //p' | sed 's/-gnu/-musl/')"; \
    rustup target add "${target}"; \
    cargo build --release --locked -p ironbus-cli --target "${target}"; \
    cp "target/${target}/release/ironbus" /ironbus; \
    mkdir /empty

# ---- runtime stage: distroless static, non-root ------------------------------------------------
FROM gcr.io/distroless/static:nonroot AS runtime
LABEL org.opencontainers.image.source="https://github.com/ELares/IronBus" \
      org.opencontainers.image.description="IronBus durable edge message queue (distroless static)" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

COPY --from=build /ironbus /usr/local/bin/ironbus

# A new volume takes over the owner of the directory that it is mounted on.
COPY --chown=65532:65532 --from=build /empty /var/lib/ironbus
COPY --chown=65532:65532 --from=build /empty /etc/ironbus

# Only the published port of a container can be reached from outside, so the broker listens on all addresses
# in there. It wants a login then, and consent if nothing encrypts the connections.
ENV IRONBUS_DATA_DIR=/var/lib/ironbus \
    IRONBUS_ADDR=0.0.0.0:7777
VOLUME ["/var/lib/ironbus"]
EXPOSE 7777

# Run as the distroless `nonroot` user (uid 65532), never root.
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/ironbus"]
CMD ["serve"]
