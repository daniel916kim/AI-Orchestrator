# Vendored Docker syscall baseline

Source: https://github.com/moby/profiles/tree/9ee3204f0d0cfa19ca2c6a7b0fcf5a2b353954ae

`docker-default.json` is the unchanged upstream seccomp baseline from that commit,
licensed under Apache-2.0; see LICENSE.moby. The application derives its optional
rootless nested-sandbox profile in seccomp.py and records the resulting digest.
