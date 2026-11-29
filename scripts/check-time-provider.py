"""Check that production code obtains wall-clock time through TimeProvider."""

import re
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "src"
DIRECT_UTC = re.compile(r"\bDateTime(?:Offset)?\s*\.\s*UtcNow\b")


def main() -> int:
    violations = []
    for directory, children, files in SOURCE.walk():
        children[:] = sorted(name for name in children if name not in {"bin", "obj"})
        for filename in sorted(files):
            if not filename.endswith(".cs"):
                continue
            path = directory / filename
            for number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
                if DIRECT_UTC.search(line):
                    violations.append(f"{path.relative_to(SOURCE.parent)}:{number}")
    if violations:
        print("Use the configured TimeProvider in these locations:", *violations, sep="\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
