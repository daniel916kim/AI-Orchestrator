# Build only from a digest-pinned reviewed Python Linux base. The private context
# must contain the official Linux binary verified against its release manifest.
# Never place authentication material in this context or image.
ARG BASE_IMAGE
FROM ${BASE_IMAGE}
COPY --chmod=0755 claude /usr/local/bin/claude
RUN test "$(claude --version)" = "2.1.319 (Claude Code)" \
    && python3 -I -B -c "import fcntl, termios, struct"
# ContainerScope supplies the non-root user, namespaces, limits, mounts and PTY.
