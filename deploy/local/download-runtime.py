#!/usr/bin/env python3
"""Download verified project-local Java 21 and pinned Conductor/JDBC jars."""
import hashlib
import json
import platform
import subprocess
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TOOLS = ROOT / ".local/tools"
TOOLS.mkdir(parents=True, exist_ok=True)


def fetch(url, target):
    subprocess.run(["curl", "-fsSL", "--retry", "2", url, "-o", str(target)], check=True)


def verified(url, target, checksum):
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        partial = target.with_suffix(target.suffix + ".part")
        fetch(url, partial)
        assert hashlib.sha256(partial.read_bytes()).hexdigest() == checksum, str(partial)
        partial.replace(target)
    assert hashlib.sha256(target.read_bytes()).hexdigest() == checksum, str(target)
    print(f"SHA-256 OK: {target.name}", flush=True)


def main():
    system = {"Darwin": "mac", "Linux": "linux"}[platform.system()]
    arch = {"arm64": "aarch64", "aarch64": "aarch64", "x86_64": "x64"}[platform.machine()]
    java_home = TOOLS / "java21"
    if not java_home.exists():
        metadata = TOOLS / "java21-metadata.json"
        fetch(f"https://api.adoptium.net/v3/assets/latest/21/hotspot?architecture={arch}&image_type=jdk&os={system}&vendor=eclipse", metadata)
        package = json.loads(metadata.read_text())[0]["binary"]["package"]
        archive = TOOLS / "java21.tar.gz"
        verified(package["link"], archive, package["checksum"])
        with tarfile.open(archive) as tar:
            top = tar.getnames()[0].split("/")[0]
            tar.extractall(TOOLS, filter="data")
        (TOOLS / top).rename(java_home)
    base = "https://repo.maven.apache.org/maven2/"
    for artifact, target, checksum in [
        ("org/conductoross/conductor-server/3.21.22/conductor-server-3.21.22-boot.jar",
         ROOT / ".local/v1-32122/conductor-server-3.21.22-boot.jar",
         "f6d3cc8ddd45c963eb14a7e04a022faef4df3b1d135b08637eacb26a04e9a540"),
        ("org/mariadb/jdbc/mariadb-java-client/3.4.1/mariadb-java-client-3.4.1.jar",
         ROOT / "deploy/mvp0/ext/mariadb-java-client-3.4.1.jar",
         "f60e4b282f1f4bdb74f0a26436ba7078a5e480b6f6702f6a7b45d9ba5e604a24"),
    ]:
        verified(base + artifact, target, checksum)


if __name__ == "__main__":
    main()
