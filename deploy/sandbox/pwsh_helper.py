import os
import sys
import tempfile

MAX_SCRIPT_BYTES = 32_768


def _fail(message: str) -> int:
    sys.stderr.write(f"{message}\n")
    sys.stderr.flush()
    return 2


def main() -> int:
    if sys.argv[1:] == ["bash"]:
        command = ["/bin/bash", "--noprofile", "--norc"]
        suffix = ".sh"
    elif sys.argv[1:] == ["pwsh"]:
        command = ["/usr/local/bin/pwsh", "-NoLogo", "-NoProfile", "-NonInteractive", "-File"]
        suffix = ".ps1"
    else:
        return _fail("Expected a configured shell profile: bash or pwsh.")

    raw = sys.stdin.buffer.read(MAX_SCRIPT_BYTES + 1)
    if len(raw) > MAX_SCRIPT_BYTES:
        return _fail(f"Shell script exceeds maximum size of {MAX_SCRIPT_BYTES} bytes.")

    try:
        script = raw.decode("utf-8")
    except UnicodeDecodeError:
        return _fail("Shell script must be valid UTF-8.")

    if not script.strip():
        return _fail("Shell script must not be blank.")
    if "\0" in script:
        return _fail("Shell script must not contain NUL bytes.")

    try:
        # A successful exec leaves the private script on the container's temporary filesystem.
        with tempfile.NamedTemporaryFile(suffix=suffix, dir="/tmp", delete_on_close=False) as script_file:
            script_file.write(raw)
            script_file.close()

            with open(os.devnull, "rb") as stdin:
                os.dup2(stdin.fileno(), 0)
            os.execv(command[0], [*command, script_file.name])
    except OSError as exc:
        return _fail(f"Failed to execute shell: {exc.strerror or exc}")


if __name__ == "__main__":
    raise SystemExit(main())
