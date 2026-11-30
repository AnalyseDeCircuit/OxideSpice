#!/usr/bin/env python3
"""Validate the complete signed helper asset set before publication."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
import zipfile
from pathlib import Path

from toml_compat import tomllib

SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
REQUIRED_ARCHIVE_FILES = (
    "LICENSE",
    "THIRD-PARTY-NOTICES.md",
    "helper-metadata.json",
    "oxide-spice-helper.cdx.json",
)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def archive_members(path: Path) -> dict[str, bytes]:
    wanted: dict[str, bytes] = {}
    if path.name.endswith(".tar.gz"):
        with tarfile.open(path, "r:gz") as archive:
            for member in archive.getmembers():
                if not member.isfile():
                    continue
                member_path = Path(member.name)
                if len(member_path.parts) != 2:
                    continue
                basename = member_path.name
                if basename not in REQUIRED_ARCHIVE_FILES:
                    continue
                if basename in wanted:
                    raise ValueError(f"duplicate {basename} in {path.name}")
                source = archive.extractfile(member)
                if source is not None:
                    wanted[basename] = source.read()
    elif path.suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            for name in archive.namelist():
                member_path = Path(name)
                if len(member_path.parts) != 2:
                    continue
                basename = member_path.name
                if basename in REQUIRED_ARCHIVE_FILES and not name.endswith("/"):
                    if basename in wanted:
                        raise ValueError(f"duplicate {basename} in {path.name}")
                    wanted[basename] = archive.read(name)
    else:
        raise ValueError(f"unsupported helper archive: {path.name}")
    missing = sorted(set(REQUIRED_ARCHIVE_FILES) - wanted.keys())
    if missing:
        raise ValueError(f"{path.name} is missing required files: {', '.join(missing)}")
    return wanted


CHECKSUMS_FILENAME = "SHA256SUMS"
CHECKSUMS_SIGNATURE_FILENAME = "SHA256SUMS.minisig"
IPC_VERSION_PATTERN = re.compile(r"pub const HELPER_IPC_PROTOCOL_VERSION:\s*u32\s*=\s*(\d+);")


def load_contract(contract_path: Path | None) -> dict:
    if contract_path is not None:
        return json.loads(contract_path.read_text(encoding="utf-8"))
    cargo = tomllib.loads(Path("Cargo.toml").read_text(encoding="utf-8"))
    version = cargo["workspace"]["package"]["version"]
    capabilities = json.loads(
        Path("release/required-capabilities.json").read_text(encoding="utf-8")
    )
    handshake_src = Path("crates/oxide-spice-helper-protocol/src/handshake.rs").read_text(
        encoding="utf-8"
    )
    match = IPC_VERSION_PATTERN.search(handshake_src)
    if match is None:
        raise ValueError("could not find HELPER_IPC_PROTOCOL_VERSION in handshake.rs")
    return {
        "helperVersion": version,
        "ipcProtocolVersion": int(match.group(1)),
        "capabilities": capabilities,
    }


def validate_checksums_file(directory: Path, expected_archives: list[Path]) -> None:
    checksums_path = directory / CHECKSUMS_FILENAME
    raw_lines = checksums_path.read_text(encoding="utf-8").splitlines(keepends=True)
    seen: dict[str, str] = {}
    for line in raw_lines:
        if not line.endswith("\n"):
            raise ValueError(f"{CHECKSUMS_FILENAME} line missing trailing newline")
        parts = line[:-1].split("  ")
        if len(parts) != 2:
            raise ValueError(f"invalid checksum line in {CHECKSUMS_FILENAME}: {line!r}")
        digest, name = parts
        if not SHA256_PATTERN.fullmatch(digest):
            raise ValueError(f"invalid SHA-256 syntax for {name} in {CHECKSUMS_FILENAME}")
        if name in seen:
            raise ValueError(f"duplicate checksum entry for {name} in {CHECKSUMS_FILENAME}")
        seen[name] = digest
    expected_names = sorted(archive.name for archive in expected_archives)
    if sorted(seen.keys()) != expected_names:
        missing = sorted(set(expected_names) - set(seen.keys()))
        unexpected = sorted(set(seen.keys()) - set(expected_names))
        raise ValueError(
            f"{CHECKSUMS_FILENAME} archive mismatch; missing={missing}, unexpected={unexpected}"
        )
    for archive in expected_archives:
        if seen[archive.name] != file_sha256(archive):
            raise ValueError(f"SHA-256 mismatch for {archive.name} in {CHECKSUMS_FILENAME}")


def validate_archive(
    archive: Path,
    target: str,
    version: str,
    contract: dict,
) -> None:
    members = archive_members(archive)
    metadata = json.loads(members["helper-metadata.json"])
    if metadata.get("helperVersion") != version:
        raise ValueError(f"helper version mismatch in {archive.name}")
    if metadata.get("target") != target:
        raise ValueError(f"helper target mismatch in {archive.name}")
    if metadata.get("ipcProtocolVersion") != contract["ipcProtocolVersion"]:
        raise ValueError(f"IPC protocol version mismatch in {archive.name}")
    if sorted(metadata.get("capabilities", [])) != sorted(contract["capabilities"]):
        raise ValueError(f"helper capability mismatch in {archive.name}")
    if not metadata.get("minimumSystemVersion") or not metadata.get("dynamicLibraries"):
        raise ValueError(f"incomplete runtime metadata in {archive.name}")

    sbom = json.loads(members["oxide-spice-helper.cdx.json"])
    component = sbom.get("metadata", {}).get("component", {})
    properties = {
        property_["name"]: property_["value"]
        for property_ in component.get("properties", [])
    }
    if sbom.get("bomFormat") != "CycloneDX" or component.get("version") != version:
        raise ValueError(f"SBOM version mismatch in {archive.name}")
    if properties.get("oxidespice:target") != target:
        raise ValueError(f"SBOM target mismatch in {archive.name}")
    if not members["LICENSE"].strip() or not members["THIRD-PARTY-NOTICES.md"].strip():
        raise ValueError(f"empty legal notice in {archive.name}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--contract", type=Path, default=None)
    parser.add_argument("--targets", type=Path, default=Path("release/targets.toml"))
    arguments = parser.parse_args()

    contract = load_contract(arguments.contract)
    version = contract["helperVersion"]
    expected_tag = f"v{version}"
    if arguments.tag != expected_tag:
        raise SystemExit(f"release tag must be {expected_tag}, got {arguments.tag}")

    targets = tomllib.loads(arguments.targets.read_text(encoding="utf-8"))["target"]
    expected_assets: set[str] = {CHECKSUMS_FILENAME, CHECKSUMS_SIGNATURE_FILENAME}
    archives: list[tuple[Path, str]] = []
    for target in targets:
        archive_name = f"oxide-spice-helper-{target['triple']}.{target['archive']}"
        archive = arguments.directory / archive_name
        archives.append((archive, target["triple"]))
        expected_assets.add(archive_name)
    actual_assets = {path.name for path in arguments.directory.iterdir() if path.is_file()}
    if actual_assets != expected_assets:
        missing = sorted(expected_assets - actual_assets)
        unexpected = sorted(actual_assets - expected_assets)
        raise SystemExit(f"release asset set mismatch; missing={missing}, unexpected={unexpected}")

    validate_checksums_file(arguments.directory, [archive for archive, _ in archives])
    for archive, target in archives:
        validate_archive(archive, target, version, contract)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
