"""Run native composition tests against the kernel fetched by a separate workspace."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import tomllib


def check_consumer(git_url: str, revision: str) -> None:
    fixture = Path(__file__).resolve().with_name("native-composition")
    with TemporaryDirectory(prefix="aios-git-consumer-") as directory:
        scratch = Path(directory)
        consumer = scratch / "consumer"
        shutil.copytree(
            fixture,
            consumer,
            ignore=shutil.ignore_patterns(".cargo", "Cargo.lock", "target"),
        )
        manifest = consumer / "Cargo.toml"
        local_dependency = 'aios-kernel = { path = "../.." }'
        manifest_text = manifest.read_text(encoding="utf-8")
        if manifest_text.splitlines().count(local_dependency) != 1:
            raise ValueError("expected the fixture workspace's path dependency")
        git_dependency = (
            f"aios-kernel = {{ git = {json.dumps(git_url)}, rev = {json.dumps(revision)} }}"
        )
        manifest.write_text(
            manifest_text.replace(local_dependency, git_dependency), encoding="utf-8"
        )

        env = {
            **os.environ,
            "CARGO_HOME": str(scratch / "cargo-home"),
            "CARGO_TARGET_DIR": str(scratch / "target"),
            "CARGO_INCREMENTAL": "0",
            "CARGO_PROFILE_TEST_DEBUG": "0",
        }
        subprocess.run(["cargo", "generate-lockfile"], cwd=consumer, env=env, check=True)
        with (consumer / "Cargo.lock").open("rb") as lockfile:
            kernel_sources = [
                package.get("source")
                for package in tomllib.load(lockfile)["package"]
                if package["name"] == "aios-kernel"
            ]
        expected = f"git+{git_url}?rev={revision}#{revision}"
        if kernel_sources != [expected]:
            raise ValueError(f"expected one kernel source {expected!r}, got {kernel_sources!r}")
        print(f"Verified consumer lockfile: {expected}", flush=True)

        subprocess.run(["cargo", "fetch", "--locked"], cwd=consumer, env=env, check=True)
        subprocess.run(
            ["cargo", "test", "--workspace", "--all-features", "--locked", "--offline"],
            cwd=consumer,
            env=env,
            check=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("git_url", help="clone URL of the published kernel repository")
    parser.add_argument("revision", help="full Git commit SHA")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.revision):
        parser.error("revision must be a full Git commit SHA")
    check_consumer(args.git_url, args.revision)


if __name__ == "__main__":
    main()
