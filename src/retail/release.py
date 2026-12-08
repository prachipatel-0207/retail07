"""Build once and deploy the same verified wheel to each environment."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from retail.environments import PROJECT, home
from retail.validation import ContractError


def verify(folder):
    folder = Path(folder).resolve()
    manifest = json.loads((folder / "release.json").read_text())
    wheel = folder / manifest["wheel"]
    if (
        wheel.parent != folder
        or not wheel.is_file()
        or hashlib.sha256(wheel.read_bytes()).hexdigest() != manifest["sha256"]
    ):
        raise ContractError("Release wheel digest does not match the release manifest")
    return manifest, wheel


def build(output):
    output = Path(output).resolve()
    if output.exists() and list(output.iterdir()):
        raise ContractError("Release output must be a new empty folder; releases are immutable")
    output.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [sys.executable, "-m", "build", "--wheel", "--no-isolation", "--outdir", str(output)],
        cwd=PROJECT,
        check=True,
    )
    wheels = list(output.glob("*.whl"))
    if len(wheels) != 1:
        raise ContractError("Exactly one wheel is required")
    commit = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=PROJECT, capture_output=True, text=True
    )
    manifest = {
        "wheel": wheels[0].name,
        "sha256": hashlib.sha256(wheels[0].read_bytes()).hexdigest(),
        "commit": commit.stdout.strip() or "working-tree",
    }
    (output / "release.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def stage(folder):
    manifest, wheel = verify(folder)
    dist = PROJECT / "dist"
    dist.mkdir(exist_ok=True)
    for old in dist.glob("*.whl"):
        archive = (
            home(PROJECT) / "state/release-archive" / hashlib.sha256(old.read_bytes()).hexdigest()
        )
        archive.mkdir(parents=True, exist_ok=True)
        shutil.copy2(old, archive / old.name)
        old.unlink()
    shutil.copy2(wheel, dist / wheel.name)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["build", "verify", "bundle-build"])
    parser.add_argument("--path")
    args = parser.parse_args()
    if args.action == "build":
        result = build(args.path or "generated/release")
    elif args.action == "verify":
        result = verify(args.path)[0]
    else:
        folder = os.environ.get("RETAIL_RELEASE_DIR")
        if not folder:
            raise ContractError(
                "Deploy an explicit built release; see docs/ENVIRONMENTS_AND_CICD.md"
            )
        result = stage(folder)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
