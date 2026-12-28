"""Restrict this process, then exec one predeclared check. Linux aarch64 only.

Landlock denies filesystem mutation; a seccomp allowlist denies networking, new
processes, signalling others and metadata changes. Both survive exec and cannot
be lifted. No helper process remains, so the check keeps the direct-child
identity. Any setup or exec failure aborts: a signal cannot satisfy a check's
expected exit code, and there is no unrestricted fallback.
"""

import ctypes
import os
import platform
import resource
import struct
import sys

LANDLOCK_CREATE_RULESET, LANDLOCK_ADD_RULE, LANDLOCK_RESTRICT_SELF = 444, 445, 446
LANDLOCK_MINIMUM_ABI = 3  # first ABI that also restricts truncation
LANDLOCK_ALL_FS = (1 << 15) - 1
LANDLOCK_READ_EXECUTE = 0b1101  # execute, read file, read directory

SECCOMP_ALLOW = 0x7FFF0000
SECCOMP_ERRNO = 0x00050000
SECCOMP_KILL = 0x80000000
AUDIT_ARCH_AARCH64 = 0xC00000B7
EPERM, ENOSYS, ENOTTY = 1, 38, 25

# aarch64 (asm-generic) numbers. Anything absent here or in _rules is EPERM.
ALLOWED = {
    "getcwd": 17,
    "eventfd2": 19,
    "epoll_create1": 20,
    "epoll_ctl": 21,
    "epoll_pwait": 22,
    "dup": 23,
    "dup3": 24,
    "statfs": 43,
    "fstatfs": 44,
    "faccessat": 48,
    "chdir": 49,
    "fchdir": 50,
    "openat": 56,
    "close": 57,
    "pipe2": 59,
    "getdents64": 61,
    "lseek": 62,
    "read": 63,
    "write": 64,
    "readv": 65,
    "writev": 66,
    "pread64": 67,
    "pwrite64": 68,
    "preadv": 69,
    "pwritev": 70,
    "sendfile": 71,
    "pselect6": 72,
    "ppoll": 73,
    "splice": 76,
    "readlinkat": 78,
    "newfstatat": 79,
    "fstat": 80,
    "exit": 93,
    "exit_group": 94,
    "waitid": 95,
    "set_tid_address": 96,
    "futex": 98,
    "set_robust_list": 99,
    "get_robust_list": 100,
    "nanosleep": 101,
    "getitimer": 102,
    "setitimer": 103,
    "timer_create": 107,
    "timer_gettime": 108,
    "timer_getoverrun": 109,
    "timer_settime": 110,
    "timer_delete": 111,
    "clock_gettime": 113,
    "clock_getres": 114,
    "clock_nanosleep": 115,
    "sched_getaffinity": 123,
    "sched_yield": 124,
    "restart_syscall": 128,
    "sigaltstack": 132,
    "rt_sigsuspend": 133,
    "rt_sigaction": 134,
    "rt_sigprocmask": 135,
    "rt_sigpending": 136,
    "rt_sigtimedwait": 137,
    "rt_sigreturn": 139,
    "getresuid": 148,
    "getresgid": 150,
    "times": 153,
    "getpgid": 155,
    "getsid": 156,
    "getgroups": 158,
    "uname": 160,
    "getrusage": 165,
    "umask": 166,
    "prctl": 167,
    "getcpu": 168,
    "gettimeofday": 169,
    "getpid": 172,
    "getppid": 173,
    "getuid": 174,
    "geteuid": 175,
    "getgid": 176,
    "getegid": 177,
    "gettid": 178,
    "sysinfo": 179,
    "getsockname": 204,
    "sendto": 206,
    "recvfrom": 207,
    "getsockopt": 209,
    "shutdown": 210,
    "sendmsg": 211,
    "recvmsg": 212,
    "brk": 214,
    "munmap": 215,
    "mremap": 216,
    "execve": 221,
    "mmap": 222,
    "fadvise64": 223,
    "mprotect": 226,
    "msync": 227,
    "mincore": 232,
    "madvise": 233,
    "wait4": 260,
    "getrandom": 278,
    "execveat": 281,
    "membarrier": 283,
    "copy_file_range": 285,
    "preadv2": 286,
    "pwritev2": 287,
    "statx": 291,
    "rseq": 293,
    "close_range": 436,
    "openat2": 437,
    "faccessat2": 439,
    "epoll_pwait2": 441,
    "futex_waitv": 449,
}
CONDITIONAL = {
    "fcntl": 25,
    "ioctl": 29,
    "kill": 129,
    "tgkill": 131,
    "socketpair": 199,
    "clone": 220,
    "prlimit64": 261,
    "clone3": 435,
}

# Descriptor duplication/flags and lock queries; no owners or advisory locks.
FCNTL_COMMANDS = (0, 1, 2, 3, 5, 1030, 1034)
F_SETFL, O_ASYNC = 4, 0o20000
# Terminal queries/modes and descriptor flags. No input injection or file attributes.
IOCTL_COMMANDS = (0x5401, 0x5402, 0x5403, 0x5404, 0x540F, 0x5413, 0x541B, 0x5421, 0x5450, 0x5451)
CLONE_THREAD = 0x10000

# Classic BPF over struct seccomp_data: nr, arch, instruction pointer, six args.
LOAD, JEQ, JSET, AND, RETURN = 0x20, 0x15, 0x45, 0x54, 0x06


def _op(code: int, k: int, true: int = 0, false: int = 0) -> bytes:
    return struct.pack("=HBBI", code, true, false, k)


def _argument(index: int, *, high: bool = False) -> bytes:
    return _op(LOAD, 16 + 8 * index + (4 if high else 0))


def _return(action: int, errno_value: int = 0) -> bytes:
    return _op(RETURN, action | errno_value)


ALLOW = _return(SECCOMP_ALLOW)
DENY = _return(SECCOMP_ERRNO, EPERM)


def _one_of(values: tuple[int, ...]) -> list[bytes]:
    return [op for value in values for op in (_op(JEQ, value, false=1), ALLOW)]


def _rules(pid: int) -> dict[str, list[bytes]]:
    """Per-syscall programs. Each one returns on every path."""
    own_process = [_argument(0), _op(JEQ, pid, false=1), ALLOW, DENY]
    return {
        "clone": [_argument(0), _op(JSET, CLONE_THREAD, false=1), ALLOW, DENY],
        # Flags live in memory seccomp cannot read; ENOSYS makes libc use clone.
        "clone3": [_return(SECCOMP_ERRNO, ENOSYS)],
        "kill": own_process,
        "tgkill": own_process,
        "prlimit64": [
            _argument(0),
            _op(JEQ, 0, false=1),
            ALLOW,
            _op(JEQ, pid, false=1),
            ALLOW,
            DENY,
        ],
        # Connected AF_UNIX stream pairs only (event-loop wakeups).
        "socketpair": [
            _argument(0),
            _op(JEQ, 1, true=1),
            DENY,
            _argument(1),
            _op(AND, 0xF),
            _op(JEQ, 1, false=1),
            ALLOW,
            DENY,
        ],
        "fcntl": [
            _argument(1),
            _op(JEQ, F_SETFL, false=4),
            _argument(2),
            _op(JSET, O_ASYNC, false=1),
            DENY,
            ALLOW,
            *_one_of(FCNTL_COMMANDS),
            DENY,
        ],
        "ioctl": [_argument(1), *_one_of(IOCTL_COMMANDS), _return(SECCOMP_ERRNO, ENOTTY)],
    }


def seccomp_program(pid: int) -> bytes:
    program = [
        _op(LOAD, 4),
        _op(JEQ, AUDIT_ARCH_AARCH64, true=1),
        _return(SECCOMP_KILL),
        _op(LOAD, 0),
    ]
    for name, rule in _rules(pid).items():
        program += [_op(JEQ, CONDITIONAL[name], false=len(rule)), *rule]
    for number in ALLOWED.values():
        program += [_op(JEQ, number, false=1), ALLOW]
    program.append(DENY)
    return b"".join(program)


class _Ruleset(ctypes.Structure):
    _fields_ = [("handled_access_fs", ctypes.c_uint64)]


class _PathBeneath(ctypes.Structure):
    _pack_ = 1
    _fields_ = [("allowed_access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]


class _Filter(ctypes.Structure):
    _fields_ = [("length", ctypes.c_ushort), ("instructions", ctypes.c_void_p)]


def _call(function: object, *arguments: object) -> int:
    result = int(function(*arguments))  # type: ignore[operator]
    if result < 0:
        raise OSError(ctypes.get_errno(), "isolation setup failed")
    return result


def restrict() -> None:
    """Irreversibly restrict the calling (single-threaded) process."""
    if sys.platform != "linux" or platform.machine() != "aarch64":
        raise OSError("unsupported check isolation host")
    libc = ctypes.CDLL(None, use_errno=True)
    syscall = libc.syscall
    syscall.restype = ctypes.c_long
    zero = ctypes.c_long(0)

    def landlock(number: int, *arguments: object) -> int:
        return _call(syscall, ctypes.c_long(number), *arguments)

    if landlock(LANDLOCK_CREATE_RULESET, None, zero, ctypes.c_long(1)) < LANDLOCK_MINIMUM_ABI:
        raise OSError("Landlock ABI is too old")
    attributes = _Ruleset(LANDLOCK_ALL_FS)
    ruleset = landlock(
        LANDLOCK_CREATE_RULESET,
        ctypes.byref(attributes),
        ctypes.c_long(ctypes.sizeof(attributes)),
        zero,
    )
    root = os.open("/", os.O_PATH | os.O_CLOEXEC)
    rule = _PathBeneath(LANDLOCK_READ_EXECUTE, root)
    landlock(LANDLOCK_ADD_RULE, ctypes.c_long(ruleset), ctypes.c_long(1), ctypes.byref(rule), zero)
    # PR_SET_NO_NEW_PRIVS
    _call(libc.prctl, 38, ctypes.c_ulong(1), zero, zero, zero)
    landlock(LANDLOCK_RESTRICT_SELF, ctypes.c_long(ruleset), zero)
    os.close(root)
    os.close(ruleset)
    program = seccomp_program(os.getpid())
    buffer = ctypes.create_string_buffer(program, len(program))
    descriptor = _Filter(len(program) // 8, ctypes.cast(buffer, ctypes.c_void_p))
    # PR_SET_SECCOMP, SECCOMP_MODE_FILTER
    _call(libc.prctl, 22, ctypes.c_ulong(2), ctypes.byref(descriptor), zero, zero)


def main() -> None:
    try:
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        restrict()
        os.execv(sys.argv[1], sys.argv[1:])
    except BaseException as error:
        os.write(2, f"check isolation failed: {type(error).__name__}\n".encode())
        os.abort()


if __name__ == "__main__":
    main()
