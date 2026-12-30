"""Prepare and check a reviewed Farwake import without executing Cargo."""

import argparse
import hashlib
import json
import os
import re
import sys
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass
from http.client import HTTPException
from pathlib import Path

from farwake_proposal import instructions, propose
from farwake_release import (
    CRATE,
    GIT,
    EvidenceError,
    GitHub,
    Release,
    latest,
    precedence,
    published,
    record,
    require,
    sha,
)

ADAPTER = Path("adapters/farwake")
EXPORT = """
/// The released ECS, exposed only by this adapter.
pub use farwake_ecs as ecs;
"""
TARGETS = (
    ("released_kernel", "checks/kernel.rs"),
    ("released_storage", "checks/storage.rs"),
)
STORAGE_TESTS = frozenset(
    {"storage_contract", "storage_rows", "storage_cache", "storage_schedule"}
)


@dataclass(frozen=True)
class Adapter:
    """Only these three files participate in the first import."""

    manifest: str
    lock: str
    library: str

    @classmethod
    def read(cls, path: Path) -> "Adapter":
        """Read a checkout or its PR base, requiring all three files."""
        return cls(
            (path / "Cargo.toml").read_text("utf-8"),
            (path / "Cargo.lock").read_text("utf-8"),
            (path / "src/lib.rs").read_text("utf-8"),
        )

    def files(self) -> dict[str, str]:
        """Return the exact project paths and UTF-8 contents for review."""
        return {
            "adapters/farwake/Cargo.toml": self.manifest,
            "adapters/farwake/Cargo.lock": self.lock,
            "adapters/farwake/src/lib.rs": self.library,
        }

    def digest(self) -> str:
        """Bind the read-only build to the independently reconstructed changes."""
        return hashlib.sha256(json.dumps(self.files(), sort_keys=True).encode()).hexdigest()

    def pin(self) -> Release | None:
        """Validate direct dependency and matching lock, or require a clean scaffold."""
        manifest = tomllib.loads(self.manifest)
        allowed = {"package", "workspace", "dependencies", "lints"}
        dependencies = manifest["dependencies"]
        if CRATE in dependencies:
            allowed.add("test")
            tests = [{"name": name, "path": path} for name, path in TARGETS]
            require(manifest.get("test") == tests, "Wrong Kernel or storage test target")
        require(set(manifest) == allowed and manifest["workspace"] == {}, "Unexpected workspace")
        require(dependencies["sparsekv"] == {"path": "../.."}, "Wrong core dependency")
        lock = tomllib.loads(self.lock)
        require(lock["version"] == 4, "Expected a Cargo v4 lock")
        packages = lock["package"]
        adapter = [p for p in packages if p["name"] == "sparsekv-farwake"]
        require(len(adapter) == 1 and "source" not in adapter[0], "Invalid adapter lock")
        require(sorted(dependencies) == sorted(adapter[0]["dependencies"]), "Wrong lock edges")
        crates = [p for p in packages if p["name"] == CRATE]
        if CRATE not in dependencies:
            require(not crates and len(dependencies) == 1, "Unverified dependency")
            require("farwake_ecs" not in self.library, "Import without a pin")
            return None
        spec = record(dependencies[CRATE])
        tag = spec["tag"]
        if not isinstance(tag, str):
            raise EvidenceError("Invalid manifest tag")
        precedence(tag)
        require(
            len(dependencies) == 2
            and set(spec) == {"git", "tag", "default-features"}
            and spec["git"] == GIT
            and spec["default-features"] is False,
            "Wrong Git pin or ECS feature selection",
        )
        require(len(crates) == 1 and EXPORT in self.library, "Missing ECS lock or export")
        package = crates[0]
        pin = Release(tag, sha(package["source"].rpartition("#")[2]), package["version"])
        require(package["source"] == pin.source, "Wrong lock source or tag")
        return pin

    def imported(self, release: Release) -> "Adapter":
        """Render the standard-library-only lock. Cargo verifies it in the read job."""
        previous = self.pin()
        if previous is None:
            manifest = self.manifest + (
                f'{CRATE} = {{ git = "{GIT}", tag = "{release.tag}", default-features = false }}\n'
            )
            manifest += "".join(
                f'\n[[test]]\nname = "{name}"\npath = "{path}"\n' for name, path in TARGETS
            )
            entry = (
                f'[[package]]\nname = "{CRATE}"\nversion = "{release.version}"\n'
                f'source = "{release.source}"\n\n'
            )
            lock = self.lock.replace("[[package]]", entry + "[[package]]", 1)
            lock = lock.replace(' "sparsekv",', ' "farwake-ecs",\n "sparsekv",', 1)
            result = Adapter(manifest, lock, self.library + EXPORT)
        else:
            require(precedence(release.tag) > precedence(previous.tag), "Not an upgrade")
            manifest = self.manifest.replace(f'tag = "{previous.tag}"', f'tag = "{release.tag}"')
            lock = self.lock.replace(
                f'version = "{previous.version}"\nsource = "{previous.source}"',
                f'version = "{release.version}"\nsource = "{release.source}"',
            )
            result = Adapter(manifest, lock, self.library)
        require(result.pin() == release, "Unexpected adapter format. Review manually.")
        return result


def verify(api: GitHub, candidate: Adapter, base: Adapter | None) -> Release | None:
    """Return the verified pin, rejecting removals, retargets and downgrades."""
    current = candidate.pin()
    old = base.pin() if base else None
    if current is None:
        require(old is None, "Cannot silently remove the Farwake import")
        return None
    if current == old:
        expected = published(api, current.tag)
    else:
        if old:
            require(precedence(current.tag) > precedence(old.tag), "Not a release upgrade")
            require(published(api, old.tag) == old, "Base pin is no longer verified")
        # Dependabot normally keeps an existing stable pin on the stable channel.
        stable = bool(old and precedence(old.tag)[3] and precedence(current.tag)[3])
        expected = latest(api, stable_only=stable)
    require(current == expected, "Pin must match the published tag, crate and commit")
    print(f"Verified {current.tag} at {current.commit}")
    return current


def _require_sources() -> None:
    for relative in (*[path for _, path in TARGETS], "src/store/mod.rs"):
        source = ADAPTER / relative
        require(source.is_file() and source.stat().st_size > 0, f"Missing {relative}")


def verify_storage_report(lines: Iterable[str]) -> None:
    """Require each storage trace and a clean, unfiltered Cargo test summary."""
    passed: set[str] = set()
    total = None
    for line in lines:
        if case := re.fullmatch(r"test (\S+) \.\.\. ok", line.strip()):
            passed.add(case[1])
        if line.startswith("test result:"):
            summary = re.match(
                r"test result: ok\. ([1-9][0-9]*) passed; 0 failed; 0 ignored; "
                r"0 measured; 0 filtered out;",
                line,
            )
            if summary is None or total is not None:
                raise EvidenceError("Expected one complete, unfiltered storage suite")
            total = int(summary[1])
    missing = STORAGE_TESTS - passed
    require(not missing, f"Missing passing storage tests {sorted(missing)}")
    require(total == len(passed), "Storage test count does not match the report")


def _report(message: str) -> None:
    print(message)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as stream:
            print(message, file=stream)


def _plan(api: GitHub, adapter: Adapter, mode: str) -> None:
    current = adapter.pin()
    if current and mode == "propose":
        return
    newest = latest(api)
    if current:
        require(published(api, current.tag) == current, "Current pin is no longer verified")
        if newest is None:
            raise EvidenceError("Published pin missing from release listing")
        require(
            precedence(newest.tag) >= precedence(current.tag),
            "Release inventory is older than the published pin",
        )
        if precedence(newest.tag) == precedence(current.tag):
            _report(f"Already tracking {current.tag} through Dependabot.")
            return
        _report(f"New release {newest.tag}. For a manual update, see docs/farwake.md.")
        if mode == "check":
            return
    if newest is None:
        require(mode != "propose", "Built release is no longer available")
        _report("No published SemVer release contains farwake-ecs yet.")
        return
    planned = adapter.imported(newest)
    _require_sources()
    if mode == "propose":
        require(planned.digest() == os.environ["BUILT_DIGEST"], "Release changed since build")
        propose(api, newest, planned.files())
        return
    _report(f"Selected {newest.tag} at {newest.commit}.")
    for path, text in planned.files().items():
        Path(path).write_text(text, encoding="utf-8", newline="\n")
    if mode == "check":
        _report(instructions(os.environ["DEFAULT_BRANCH"]))
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="ascii") as output:
            print(f"digest={planned.digest()}", file=output)


def _main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "mode", choices=("verify", "check", "prepare", "propose", "storage-report")
    )
    parser.add_argument("--base", type=Path, help="PR base checkout for verification")
    args = parser.parse_args()
    if args.mode == "storage-report":
        verify_storage_report(sys.stdin)
        return
    api = GitHub(os.getenv("GH_TOKEN", ""))
    adapter = Adapter.read(ADAPTER)
    if args.mode == "verify":
        base = None
        if args.base:
            require((args.base / "Cargo.toml").is_file(), "Missing PR base")
            if (args.base / ADAPTER).exists():
                base = Adapter.read(args.base / ADAPTER)
        if verify(api, adapter, base):
            _require_sources()
            if output := os.getenv("GITHUB_OUTPUT"):
                with Path(output).open("a", encoding="ascii") as stream:
                    print("pinned=true", file=stream)
    else:
        _plan(api, adapter, args.mode)


if __name__ == "__main__":
    try:
        _main()
    except (EvidenceError, PermissionError) as error:
        sys.exit(str(error))
    except (KeyError, OSError, TypeError, ValueError, AttributeError, HTTPException) as error:
        sys.exit(f"Incomplete or unavailable Farwake evidence ({type(error).__name__})")
