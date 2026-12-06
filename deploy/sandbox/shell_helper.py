import os
import pathlib
import sys
import tempfile


def _write_script(raw: bytes, suffix: str) -> str:
    script = raw.decode("utf-8")
    if len(raw) > 32768 or not script.strip() or "\0" in script:
        msg = "Invalid shell script"
        raise ValueError(msg)

    with tempfile.NamedTemporaryFile(suffix=suffix, dir="/tmp", delete=False) as handle:
        handle.write(raw)
        return handle.name


def main() -> int:
    if sys.argv[1:] == ["bash"]:
        command = ["/bin/bash", "--noprofile", "--norc"]
        suffix = ".sh"
    elif sys.argv[1:] == ["pwsh"]:
        command = ["/usr/local/bin/pwsh", "-NoLogo", "-NoProfile", "-NonInteractive", "-File"]
        suffix = ".ps1"
    else:
        sys.stderr.write("Invalid shell profile\n")
        return 2

    raw = sys.stdin.buffer.read(32769)
    try:
        name = _write_script(raw, suffix)
        with pathlib.Path(os.devnull).open("rb") as stdin:
            os.dup2(stdin.fileno(), 0)
        # Trusted absolute shell path inside the isolated sandbox container.
        os.execv(command[0], [*command, name])
    except ValueError, OSError:
        sys.stderr.write("Shell execution could not start\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
