# Purpose: Create a Python 3.12 venv and install locked dependencies, contract wheel, and app.
# Notes: Requires uv and private artifact access; --dev adds tools and --ssh-key uses a deploy key.
# Install the published contract wheel without a sibling service checkout or editable source.

"""Create this project's venv and install locked dependencies + verified release wheel."""

import argparse
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


# Purpose: Parse setup options and install locked dependencies, the verified contract, and backend.
# References: scripts/bootstrap.py:<module> calls main under its __main__ guard; CLI invocation in
# .github/workflows/ci.yml:jobs.backend (dependency installation step); README.md:Install and
# configure documents manual invocation.
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dev", action="store_true")
    parser.add_argument("--ssh-key")
    args = parser.parse_args()
    python = ROOT / ".venv/bin/python"
    if not python.exists():
        subprocess.run(["uv", "venv", "--python", "3.12", ".venv"], cwd=ROOT, check=True)
    subprocess.run(
        [str(python), "-c", "import sys; assert sys.version_info[:2] == (3, 12)"], check=True
    )
    subprocess.run(
        [str(python), "scripts/fetch_contract.py"]
        + (["--ssh-key", args.ssh_key] if args.ssh_key else []),
        cwd=ROOT,
        check=True,
    )
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(python),
            "--require-hashes",
            "-r",
            "requirements-dev.lock" if args.dev else "requirements.lock",
        ],
        cwd=ROOT,
        check=True,
    )
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(python),
            "--no-deps",
            ".artifacts/local_llm_contract-1.0.0-py3-none-any.whl",
            ".",
        ],
        cwd=ROOT,
        check=True,
    )


if __name__ == "__main__":
    main()
