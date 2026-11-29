"""Pinned runtime package, including the unchanged parser/model/UI dependencies."""
import hashlib
import json
from pathlib import Path
from . import BUILD, RuntimeErrorCode

ROOT = Path(__file__).resolve().parents[2]


def package_files(root=ROOT):
    names = set()
    for folder in ("userid_product", "contracts/userid"):
        for p in (root / folder).rglob("*"):
            if p.is_file() and p.suffix in (".py", ".sql", ".json", ".html", ".css", ".woff2", ".txt"):
                names.add(p.relative_to(root).as_posix())
    names.discard("userid_product/runtime/MANIFEST.json")
    for manifest in (root / "compact_product/MANIFEST.json", root / "compact_behavior/MANIFEST.json"):
        m = json.loads(manifest.read_text(encoding="utf-8"))
        prefix = "compact_behavior/" if manifest.parent.name == "compact_behavior" else ""
        names.update(prefix + n for n in m["files_sha256"])
        names.add(manifest.relative_to(root).as_posix())
    names.update(("requirements-userid.txt", "requirements-userid-web.txt", "requirements-userid-runtime.txt",
                  "contracts/__init__.py", "tools/inspect_userid_host.py"))
    return {n: hashlib.sha256((root / n).read_bytes()).hexdigest() for n in sorted(names)}


def verify(root=ROOT):
    from compact_product.version import verify as legacy_verify
    legacy = legacy_verify(root)
    m = json.loads((root / "userid_product/runtime/MANIFEST.json").read_text(encoding="utf-8"))
    actual = package_files(root)
    if m.get("build") != BUILD or actual != m.get("files_sha256"):
        raise RuntimeErrorCode("RUNTIME_PACKAGE_DRIFT")
    digest = hashlib.sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
    return dict(build=BUILD, source_sha256=digest, files=len(actual), legacy=legacy)


def write():
    (ROOT / "userid_product/runtime/MANIFEST.json").write_text(
        json.dumps(dict(build=BUILD, files_sha256=package_files()), indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    write()
