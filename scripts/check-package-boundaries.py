"""Check source project classification and the actual NuGet release artifacts."""

import argparse
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]


def projects(group: str) -> set[Path]:
    solution = json.loads((ROOT / f"HostLoom.{group}.slnf").read_text(encoding="utf-8"))
    return {ROOT / path for path in solution["solution"]["projects"] if path.startswith("src/")}


def check_sources() -> tuple[set[str], set[str]]:
    core = projects("Core")
    experimental = projects("Experimental")
    sources = set((ROOT / "src").rglob("*.csproj"))
    invalid = (sources ^ (core | experimental)) | (core & experimental)
    if invalid:
        raise SystemExit(f"Classify every source project exactly once: {sorted(invalid)}")

    packages: set[str] = set()
    excluded: set[str] = set()
    for path in sorted(sources):
        project = ET.parse(path)
        name = project.findtext(".//PackageId") or path.stem
        packable = project.findtext(".//IsPackable") != "false"
        marked = project.find(".//Import[@Project='../Experimental.props']") is not None
        if marked != (path in experimental) or (marked and packable):
            raise SystemExit(f"Check Experimental.props and IsPackable in {path}")
        if marked:
            excluded.update((name.casefold(), path.stem.casefold()))
            continue
        if packable:
            packages.add(name.casefold())
        for reference in project.iter("ProjectReference"):
            target = (path.parent / reference.attrib["Include"].replace("\\", "/")).resolve()
            if target not in core:
                raise SystemExit(f"{path.name} references a non-core project: {target}")
    return packages, excluded


def check_packages(directory: Path, expected: set[str], excluded: set[str]) -> None:
    packed: set[str] = set()
    for path in sorted(directory.glob("*.nupkg")):
        with ZipFile(path) as archive:
            (manifest,) = [entry for entry in archive.namelist() if entry.endswith(".nuspec")]
            metadata = ET.fromstring(archive.read(manifest))
            name = metadata.findtext("./{*}metadata/{*}id")
            if not name or name.casefold() in packed:
                raise SystemExit(f"Missing or duplicate package ID in {path.name}")
            packed.add(name.casefold())
            contents = {
                entry.attrib["id"].casefold() for entry in metadata.findall(".//{*}dependency")
            }
            contents.update(
                Path(entry).stem.casefold()
                for entry in archive.namelist()
                if entry.lower().endswith(".dll")
            )
            if contents & excluded:
                raise SystemExit(
                    f"{path.name} includes experimental code: {sorted(contents & excluded)}"
                )
    if packed != expected:
        raise SystemExit(
            f"Missing packages: {sorted(expected - packed)}. Unexpected: {sorted(packed - expected)}"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--packages", type=Path, required=True)
    args = parser.parse_args()
    packages, excluded = check_sources()
    check_packages(args.packages, packages, excluded)
    print(
        f"Verified {len(packages)} core packages and excluded {len(excluded)} experimental projects."
    )
