"""Guest-only PTY setup before exec; mounted read-only by the owning boundary."""

import fcntl
import os
import struct
import sys
import termios


def main() -> None:
    rows, columns = int(sys.argv[1]), int(sys.argv[2])
    fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))
    settings = termios.tcgetattr(0)
    settings[1] &= ~termios.OPOST
    settings[3] &= ~(termios.ECHO | termios.ECHONL)
    termios.tcsetattr(0, termios.TCSANOW, settings)
    os.makedirs("/home/agent/.codex", mode=0o700, exist_ok=True)
    os.execv(sys.argv[3], sys.argv[3:])


if __name__ == "__main__":
    main()
