import os
import sys
import tempfile

MAX_SCRIPT_BYTES = 32_768
PWSH_BIN = "/usr/local/bin/pwsh"


def _fail(message: str) -> int:
    sys.stderr.write(f"{message}\n")
    sys.stderr.flush()
    return 2


def main() -> int:
    raw = sys.stdin.buffer.read(MAX_SCRIPT_BYTES + 1)
    if len(raw) > MAX_SCRIPT_BYTES:
        return _fail(f"PowerShell script exceeds maximum size of {MAX_SCRIPT_BYTES} bytes.")

    try:
        script = raw.decode("utf-8")
    except UnicodeDecodeError:
        return _fail("PowerShell script must be valid UTF-8.")

    if not script.strip():
        return _fail("PowerShell script must not be blank.")
    if "\0" in script:
        return _fail("PowerShell script must not contain NUL bytes.")

    fd = -1
    script_path: str | None = None
    try:
        fd, script_path = tempfile.mkstemp(prefix="barmaley_ps_", suffix=".ps1", dir="/tmp")
        os.fchmod(fd, 0o600)
        encoded = script.encode("utf-8")
        view = memoryview(encoded)
        written = 0
        while written < len(view):
            written += os.write(fd, view[written:])
        os.close(fd)
        fd = -1

        devnull_fd = os.open(os.devnull, os.O_RDONLY)
        try:
            os.dup2(devnull_fd, 0)
        finally:
            if devnull_fd != 0:
                os.close(devnull_fd)

        os.execv(PWSH_BIN, [PWSH_BIN, "-NoLogo", "-NoProfile", "-NonInteractive", "-File", script_path])
    except OSError as exc:
        if fd != -1:
            try:
                os.close(fd)
            except OSError:
                pass
        if script_path is not None:
            try:
                os.unlink(script_path)
            except OSError:
                pass
        return _fail(f"Failed to execute PowerShell: {exc.strerror or exc}")


if __name__ == "__main__":
    raise SystemExit(main())
