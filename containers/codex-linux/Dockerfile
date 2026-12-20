# Build explicitly with a reviewed Python 3.12 Linux base pinned by registry digest.
# The private build context must contain the verified official Linux package
# extracted as codex-package/. Preserve its helper/resource layout. No host
# authentication is copied.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
RUN apt-get update \
    && apt-get install -y --no-install-recommends bubblewrap git \
    && rm -rf /var/lib/apt/lists/*
COPY codex-package/ /usr/local/
RUN test -x /usr/local/bin/codex \
    && test -x /usr/local/bin/codex-code-mode-host \
    && test -x /usr/local/bin/codex-exec-server \
    && test -x /usr/local/codex-resources/bwrap \
    && test -x /usr/local/codex-path/rg \
    && test -f /usr/local/codex-package.json
RUN python3 -I -B -c "import fcntl, termios, struct"
# User, readonly rootfs, namespaces, resources, mounts and entrypoint are all
# enforced by ContainerScope. The image is never run with its default entrypoint.
