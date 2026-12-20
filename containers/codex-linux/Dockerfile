# Build explicitly with a reviewed Python 3.12 Linux base pinned by registry digest.
# The build context must be a private directory containing the matching official
# Linux Codex binary named codex-linux. No host authentication is copied.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
RUN apt-get update \
    && apt-get install -y --no-install-recommends bubblewrap git \
    && rm -rf /var/lib/apt/lists/*
COPY --chmod=0555 codex-linux /usr/local/bin/codex
RUN python3 -I -B -c "import fcntl, termios, struct"
# User, readonly rootfs, namespaces, resources, mounts and entrypoint are all
# enforced by ContainerScope. The image is never run with its default entrypoint.
