import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.docker
def test_shell_image_smoke(tmp_path: Path, sandbox_image: str) -> None:
    # Verify both shell profiles directly through the image entry helper.
    docker = shutil.which("docker")
    assert docker is not None, "docker CLI is required"
    (tmp_path / "sample.txt").write_text("hello\n", encoding="utf-8")
    tmp_path.chmod(0o755)

    for shell, script in (("bash", "cat /workspace/sample.txt"), ("pwsh", "Get-Content /workspace/sample.txt")):
        cmd = [
            docker,
            "run",
            "--rm",
            "-i",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            "--user=1000:1000",
            "--cpus=1",
            "--memory=256m",
            "--memory-swap=256m",
            "--pids-limit=64",
            "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=64m",
            "--mount",
            f"type=bind,src={tmp_path},dst=/workspace,readonly",
            "--pull=never",
            "--",
            sandbox_image,
            "python3",
            "-I",
            "/opt/sandbox/shell_helper.py",
            shell,
        ]

        result = subprocess.run(
            cmd,
            input=script,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

        assert result.returncode == 0, result.stderr
        assert "hello" in result.stdout
