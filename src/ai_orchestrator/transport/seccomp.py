"""Pinned default-deny Docker baseline plus rootless inner-sandbox operations.

The kernel still requires namespace-scoped capabilities for mount/setns operations.
The outer container drops all capabilities and cannot join host namespaces. This
is explicit opt-in for nested sandboxing, never an unconfined seccomp profile.
See policies/SOURCE.md for the vendored baseline and Apache-2.0 attribution.
"""

import hashlib
import json
from pathlib import Path

BASELINE_SHA256 = "3320527d4568265ac97a077609b1bfd4cfd0d789eeb9239b7e094b1526675406"
NESTED_OPERATIONS = ("clone", "unshare", "mount", "umount2", "pivot_root", "setns")


def nested_policy() -> dict[str, object]:
    raw = Path(__file__).with_name("policies").joinpath("docker-default.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != BASELINE_SHA256:
        raise ValueError("nested-sandbox syscall baseline differs from reviewed source")
    policy = json.loads(raw)
    if policy.get("defaultAction") != "SCMP_ACT_ERRNO":
        raise ValueError("nested-sandbox profile must retain default-deny behavior")
    policy["syscalls"].append({"names": list(NESTED_OPERATIONS), "action": "SCMP_ACT_ALLOW"})
    return dict(policy)
