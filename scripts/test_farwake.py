"""Offline release, Cargo boundary and branch fixtures. No GitHub calls or builds."""

import base64
import io
import os
import tempfile
import unittest
from contextlib import chdir, redirect_stdout
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from farwake import ADAPTER, Adapter, _plan, verify, verify_storage_report
from farwake_proposal import API, BRANCH, REF, REPOSITORY, propose
from farwake_release import (
    REPO,
    EvidenceError,
    GitHub,
    Record,
    Release,
    WriteDenied,
    latest,
    precedence,
)

BASE = "a" * 40
HEAD = "b" * 40
TREE = "c" * 40
SCAFFOLD = Adapter(
    """[package]
name = "sparsekv-farwake"
version = "0.1.0"
[workspace]
[lints.rust]
unsafe_code = "forbid"
[dependencies]
sparsekv = { path = "../.." }
""",
    """version = 4

[[package]]
name = "sparsekv"
version = "0.1.0"

[[package]]
name = "sparsekv-farwake"
version = "0.1.0"
dependencies = [
 "sparsekv",
]
""",
    "pub use sparsekv::Kv;\n",
)


def _release(tag: str) -> Record:
    return {
        "draft": False,
        "tag_name": tag,
        "published_at": "2026-01-01T00:00:00Z",
        "prerelease": "-" in tag,
    }


def _blob(oid: str, manifest: str) -> Record:
    return {
        "sha": oid,
        "content": base64.b64encode(manifest.encode()).decode(),
        "encoding": "base64",
        "size": len(manifest),
    }


def _presence_fixture() -> None:
    # These tests exercise the importer's file preflight only. Cargo compiles
    # the real sources separately in the read-only release job.
    for name in ("checks/kernel.rs", "checks/storage.rs", "src/store/mod.rs"):
        path = ADAPTER / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("// source presence fixture\n", encoding="utf-8")


class ReleaseFixture(unittest.TestCase):
    """Exercise real metadata traversal against a small Git object database."""

    def setUp(self) -> None:
        self.api = GitHub()
        self.objects: dict[str, object] = {}
        self.calls: list[str] = []
        self.rows: list[Record] = []
        self.page_one = f"{REPO}/releases?per_page=100&page=1"
        self.objects[self.page_one] = self.rows
        self.enterContext(patch.object(GitHub, "_request", side_effect=self._request))
        self.enterContext(patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}))

    def _request(self, path: str, data: Record | None) -> tuple[object, bool]:
        self.assertIsNone(data)
        self.calls.append(path)
        return self.objects[path], False

    def _add(self, tag: str, *, legacy: bool = False, annotated: bool = False) -> Release:
        row = _release(tag)
        self.rows.append(row)
        self.objects[f"{REPO}/releases/tags/{tag}"] = row
        start = len(self.rows) * 10
        commit, root, crates, ecs, blob, workspace, note = (
            f"{start + n:040x}" for n in range(7)
        )
        target = {"type": "commit", "sha": commit}
        self.objects[f"{REPO}/git/tags/{note}"] = {"sha": note, "object": target}
        self.objects[f"{REPO}/git/ref/tags/{tag}"] = {
            "ref": f"refs/tags/{tag}",
            "object": {"type": "tag", "sha": note} if annotated else target,
        }
        self.objects[f"{REPO}/git/commits/{commit}"] = {"sha": commit, "tree": {"sha": root}}
        crate = "engine-ecs" if legacy else "farwake-ecs"
        for oid, children in (
            (root, [("crates", crates, "tree"), ("Cargo.toml", workspace, "blob")]),
            (crates, [(crate, ecs, "tree")]),
            (ecs, [("Cargo.toml", blob, "blob")]),
        ):
            self.objects[f"{REPO}/git/trees/{oid}"] = {
                "sha": oid,
                "truncated": False,
                "tree": [{"path": p, "type": k, "sha": s} for p, s, k in children],
            }
        version = tag.removeprefix("v")
        self.objects[f"{REPO}/git/blobs/{workspace}"] = _blob(
            workspace, f'[workspace.package]\nversion = "{version}"'
        )
        self.objects[f"{REPO}/git/blobs/{blob}"] = _blob(
            blob, f'[package]\nname = "{crate}"\nversion.workspace = true'
        )
        return Release(tag, commit, version)

    def test_exact_page_boundary_and_annotated_prerelease(self) -> None:
        self._add("v0.12.0")
        self._add("v0.13.0-experimental.2")
        self._add("v0.14.0", legacy=True)
        winner = self._add("v0.13.0-experimental.10", annotated=True)
        self.objects[f"{REPO}/releases?per_page=100&page=2"] = [self.rows.pop()]
        self.rows.extend([{"draft": True}] * (100 - len(self.rows)))
        self.assertEqual(latest(self.api), winner)
        self.assertFalse(any("v0.12.0" in path for path in self.calls))

    def test_announced_missing_page_and_mid_scan_move(self) -> None:
        release = self._add("v2.3.4")
        with patch.object(GitHub, "page", side_effect=[(self.rows, True), ([], False)]):
            with self.assertRaisesRegex(EvidenceError, "Missing release page"):
                latest(self.api)
        path = f"{REPO}/git/ref/tags/{release.tag}"

        def retarget(url: str, data: Record | None) -> tuple[object, bool]:
            if url == path and url in self.calls:
                return {"ref": f"refs/tags/{release.tag}", "object": {
                    "sha": HEAD, "type": "commit"
                }}, False
            return self._request(url, data)

        with patch.object(GitHub, "_request", side_effect=retarget):
            with self.assertRaisesRegex(EvidenceError, "moved during inspection"):
                latest(self.api)

    def test_no_released_crate(self) -> None:
        self.assertIsNone(latest(self.api))
        self._add("v0.1.0", legacy=True)
        self.rows.extend([_release("nightly"), {**_release("v4.0.0"), "draft": True}])
        self.assertIsNone(latest(self.api))

    def test_stable_and_semver_boundaries(self) -> None:
        self._add("v2.0.0-rc.2")
        stable = self._add("v2.0.0")
        self.assertEqual(latest(self.api), stable)
        self.assertLess(precedence("1.0.0-2"), precedence("v1.0.0-alpha"))
        self.assertEqual(precedence("1.0.0+build.42"), precedence("v1.0.0"))
        for bad in ("v1.02.0", "v1.2.0-01", "v1.2", "v1.2.0\n"):
            with self.subTest(tag=bad), self.assertRaises(EvidenceError):
                precedence(bad)

    def test_bad_evidence_cannot_fall_back_to_an_older_version(self) -> None:
        self._add("v1.0.0")
        self._add("v2.0.0")
        tree = f"{REPO}/git/trees/{21:040x}"
        self.objects[tree] = {"sha": f"{21:040x}", "truncated": True, "tree": []}
        with self.assertRaisesRegex(EvidenceError, "Incomplete tree"):
            latest(self.api)
        self.rows.append({"draft": False, "tag_name": "v3.0.0", "published_at": None})
        with self.assertRaisesRegex(EvidenceError, "Incomplete release"):
            latest(self.api)

    def test_tag_only_and_moved_tags(self) -> None:
        release = self._add("v1.2.3")
        imported = SCAFFOLD.imported(release)
        self.rows.clear()
        with self.assertRaisesRegex(EvidenceError, "published tag"):
            verify(self.api, imported, SCAFFOLD)
        self.rows.append(_release(release.tag))
        moved = SCAFFOLD.imported(replace(release, commit=HEAD))
        with self.assertRaisesRegex(EvidenceError, "published tag"):
            verify(self.api, moved, moved)
        with self.assertRaisesRegex(EvidenceError, "upgrade"):
            verify(self.api, moved, imported)

    def test_upgrade_requires_original_release_to_remain_published_and_pinned(self) -> None:
        old = self._add("v1.0.0")
        base = SCAFFOLD.imported(old)
        candidate = base.imported(self._add("v1.1.0"))
        verify(self.api, candidate, base)
        ref = f"{REPO}/git/ref/tags/{old.tag}"
        moved = {"ref": f"refs/tags/{old.tag}", "object": {"type": "commit", "sha": HEAD}}
        commit = {"sha": HEAD, "tree": {"sha": f"{11:040x}"}}
        changes = {ref: moved, f"{REPO}/git/commits/{HEAD}": commit}
        with patch.dict(self.objects, changes), self.assertRaisesRegex(EvidenceError, "Base pin"):
            verify(self.api, candidate, base)
        url = f"{REPO}/releases/tags/{old.tag}"
        with patch.dict(self.objects, {url: {**_release(old.tag), "draft": True}}):
            with self.assertRaisesRegex(EvidenceError, "no matching published release"):
                verify(self.api, candidate, base)

    def test_reject_wrong_git_lock_or_package_version(self) -> None:
        release = self._add("v1.2.3")
        imported = SCAFFOLD.imported(release)
        verify(self.api, imported, SCAFFOLD)
        for bad in (
            replace(imported, manifest=imported.manifest.replace("Farwake-Engine", "other")),
            replace(imported, lock=imported.lock.replace("Farwake-Engine", "other")),
            replace(imported, lock=imported.lock.replace("tag=v1.2.3", "tag=v1.2.2")),
            replace(imported, lock=imported.lock.replace('"1.2.3"', '"1.2.2"')),
            replace(imported, library=SCAFFOLD.library),
            replace(imported, manifest=imported.manifest.split("[[test]]")[0]),
            replace(imported, lock=SCAFFOLD.lock),
        ):
            with self.subTest(lock=bad.lock), self.assertRaises(EvidenceError):
                verify(self.api, bad, SCAFFOLD)
        with self.assertRaisesRegex(EvidenceError, "remove"):
            verify(self.api, SCAFFOLD, imported)

    def test_initial_and_updated_pins_require_both_targets_and_no_features(self) -> None:
        first = SCAFFOLD.imported(self._add("v1.0.0"))
        update = first.imported(self._add("v1.1.0"))
        for candidate, base in ((first, SCAFFOLD), (update, first)):
            manifest = candidate.manifest
            self.assertIn("default-features = false", manifest)
            for invalid in (
                manifest.replace(", default-features = false", ""),
                manifest.replace("default-features = false", "default-features = true"),
                manifest.replace("default-features = false", "default-features = 0"),
                manifest.replace("false }", 'false, features = ["extra"] }'),
                manifest.replace("checks/storage.rs", "checks/kernel.rs"),
                manifest.replace("released_storage", "unrelated"),
                manifest.rsplit("[[test]]", 1)[0],
            ):
                with self.subTest(manifest=invalid), self.assertRaises(EvidenceError):
                    verify(self.api, replace(candidate, manifest=invalid), base)

    def test_missing_storage_blocks_bootstrap_before_any_output(self) -> None:
        self._add("v1.0.0")
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            with patch.dict(os.environ, {"GITHUB_OUTPUT": "result", "DEFAULT_BRANCH": "main"}):
                for path in ("checks/storage.rs", "src/store/mod.rs"):
                    _presence_fixture()
                    (ADAPTER / path).unlink()
                    with self.subTest(path=path), self.assertRaisesRegex(EvidenceError, path):
                        _plan(self.api, SCAFFOLD, "check")
                    self.assertFalse(Path("result").exists())
                    self.assertFalse((ADAPTER / "Cargo.toml").exists())
                _presence_fixture()
                _plan(self.api, SCAFFOLD, "check")
                planned = Adapter.read(ADAPTER)
                self.assertEqual(Path("result").read_text().strip(), f"digest={planned.digest()}")

    def test_native_updates_can_stay_stable(self) -> None:
        old = SCAFFOLD.imported(self._add("v1.0.0"))
        stable = old.imported(self._add("v1.1.0"))
        preview = stable.imported(self._add("v1.2.0-rc.1"))
        self.assertEqual(old.library, stable.library)
        verify(self.api, old, old)
        verify(self.api, stable, old)
        verify(self.api, preview, stable)
        with self.assertRaisesRegex(EvidenceError, "published tag"):
            verify(self.api, stable, SCAFFOLD)
        with self.assertRaisesRegex(EvidenceError, "upgrade"):
            verify(self.api, old, stable)
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            with redirect_stdout(io.StringIO()) as log:
                _plan(self.api, stable, "check")
                _plan(self.api, stable, "propose")
            self.assertIn("v1.2.0-rc.1", log.getvalue())
            self.assertFalse(ADAPTER.exists())

    def test_handoff_rejects_stale_inventory(self) -> None:
        self._add("v1.0.0")
        current = SCAFFOLD.imported(self._add("v2.0.0"))
        self.rows.pop()
        with self.assertRaisesRegex(EvidenceError, "older than"):
            _plan(self.api, current, "check")
        self.rows.clear()
        with self.assertRaisesRegex(EvidenceError, "no longer available"):
            _plan(self.api, SCAFFOLD, "propose")

    def test_repeatable_manual_import_and_build_binding(self) -> None:
        release = self._add("v0.13.0-experimental.1")
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            _presence_fixture()
            _plan(self.api, SCAFFOLD, "prepare")
            imported = Adapter.read(ADAPTER)
            self.assertEqual(imported.pin(), release)
            self.assertIn("pub use farwake_ecs as ecs;", imported.library)
            self.assertIn('path = "checks/kernel.rs"', imported.manifest)
            self.assertIn('path = "checks/storage.rs"', imported.manifest)
            self.assertEqual(len(imported.files()), 3)
            self.assertFalse(Path("Cargo.lock").exists())
            self.assertFalse(Path("service/Cargo.lock").exists())
            _plan(self.api, imported, "prepare")
            self.assertEqual(Adapter.read(ADAPTER), imported)
            with patch.dict(os.environ, {"BUILT_DIGEST": "wrong"}):
                with self.assertRaisesRegex(EvidenceError, "changed since build"):
                    _plan(self.api, SCAFFOLD, "propose")


def _target(branch: str, commit: str) -> Record:
    return {"repo": {"full_name": REPOSITORY}, "ref": branch, "sha": commit}


def _draft() -> Record:
    return {
        "number": 42,
        "draft": True,
        "head": _target(BRANCH, HEAD),
        "base": _target("main", BASE),
    }


class ProposalFixture(unittest.TestCase):
    """Model restricted writes, interrupted retries and duplicate reviews."""

    def setUp(self) -> None:
        self.release = Release("v1.2.3", "d" * 40, "1.2.3")
        self.changes = SCAFFOLD.imported(self.release).files()
        self.branch = False
        self.pull = False
        self.response = _draft()
        self.tips = {BRANCH: HEAD, "main": BASE}
        self.confirmed: list[str] = []
        self.alternate = False
        self.denied = ""
        self.tree = TREE
        self.writes: list[str] = []
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "GITHUB_SHA": BASE,
                    "GITHUB_REF": "refs/heads/main",
                    "DEFAULT_BRANCH": "main",
                    "GITHUB_REPOSITORY": REPOSITORY,
                    "GITHUB_EVENT_NAME": "schedule",
                },
            )
        )
        self.enterContext(patch.object(GitHub, "_request", side_effect=self._request))

    def _request(self, path: str, data: Record | None) -> tuple[object, bool]:
        endpoint = path.removeprefix(API)
        if data is not None:
            self.writes.append(endpoint)
            if endpoint == self.denied:
                raise WriteDenied("Permission denied")
            if endpoint == "/git/trees":
                self.assertEqual(data["base_tree"], BASE)
                return {"sha": TREE}, False
            if endpoint == "/git/commits":
                self.assertEqual(data["parents"], [BASE])
                return {"sha": HEAD}, False
            if endpoint == "/git/refs":
                self.assertEqual(data, {"ref": REF, "sha": HEAD})
                self.assertFalse(self.branch)
                self.branch = True
                return {}, False
            self.assertEqual(endpoint, "/pulls")
            self.assertTrue(data["draft"])
            self.assertEqual(data["head"], BRANCH)
            self.assertEqual(data["base"], "main")
            self.pull = True
            return self.response, False
        if self.pull and endpoint.startswith("/git/ref/heads/"):
            branch = endpoint.removeprefix("/git/ref/heads/")
            self.confirmed.append(branch)
            return {"ref": f"refs/heads/{branch}", "object": {"sha": self.tips[branch]}}, False
        if endpoint == "/git/ref/heads/main":
            return {"ref": "refs/heads/main", "object": {"sha": BASE}}, False
        if endpoint.startswith("/pulls?state=all&head="):
            return [{"number": 42}] if self.pull else [], False
        if endpoint.startswith("/pulls?state=open&base=main"):
            return [{"number": 73}] if self.alternate else [], False
        if endpoint.startswith("/pulls/73/files?"):
            if endpoint.endswith("&page=1"):
                return [{"filename": "README.md"}], True
            return [{"filename": "adapters/farwake/Cargo.toml"}], False
        if endpoint == f"/git/commits/{BASE}":
            return {"sha": BASE, "tree": {"sha": BASE}}, False
        ref = {"ref": REF, "object": {"sha": HEAD}}
        if endpoint == f"/git/matching-refs/heads/{BRANCH}":
            return [ref] if self.branch else [], False
        if endpoint == f"/git/commits/{HEAD}":
            return {"sha": HEAD, "tree": {"sha": self.tree}, "parents": [{"sha": BASE}]}, False
        self.assertEqual(endpoint, f"/git/ref/heads/{BRANCH}")
        return ref, False

    def test_permission_fallback_and_duplicate_safe_retry(self) -> None:
        for denial in ("/git/trees", "/pulls"):
            self.denied = denial
            with redirect_stdout(io.StringIO()) as log, self.assertRaises(WriteDenied):
                propose(GitHub(), self.release, self.changes)
            self.assertIn("prepare", log.getvalue())
            self.assertIn(f"/compare/main...{BRANCH}", log.getvalue())
            self.assertIn(f"gh pr create --draft --head {BRANCH}", log.getvalue())
        self.denied = ""
        with redirect_stdout(io.StringIO()) as log:
            propose(GitHub(), self.release, self.changes)
        self.assertIn(f"Opened draft https://github.com/{REPOSITORY}/pull/42", log.getvalue())
        self.assertCountEqual(self.confirmed, [BRANCH, "main"])
        writes = self.writes.copy()
        propose(GitHub(), self.release, self.changes)
        self.assertEqual(writes.count("/git/refs"), 1)
        self.assertEqual(writes, self.writes)
        self.assertTrue(self.pull)

    def _expect_manual_review(self) -> None:
        self.pull = False
        self.writes.clear()
        self.confirmed.clear()
        with redirect_stdout(io.StringIO()) as log:
            with self.assertRaisesRegex(EvidenceError, "manual review"):
                propose(GitHub(), self.release, self.changes)
        self.assertNotIn("Opened draft", log.getvalue())
        self.assertEqual(self.writes.count("/pulls"), 1)
        self.assertEqual(self.writes[-1], "/pulls")

    def test_missing_draft_evidence_stops_after_one_post(self) -> None:
        for field in ("number", "draft", "head", "base"):
            with self.subTest(field=field):
                self.response = _draft()
                del self.response[field]
                self._expect_manual_review()
        self.response = {**_draft(), "draft": False}
        self._expect_manual_review()

    def test_reject_moved_or_substituted_draft_endpoints(self) -> None:
        for side, branch, commit in (("head", BRANCH, HEAD), ("base", "main", BASE)):
            for mismatch in (
                {"ref": "other"},
                {"sha": TREE},
                {"repo": None},
                {"repo": {"full_name": "other/SparseKV"}},
            ):
                with self.subTest(side=side, mismatch=mismatch):
                    self.response = _draft()
                    self.response[side] = {**_target(branch, commit), **mismatch}
                    self._expect_manual_review()

    def test_live_tips_must_still_match_after_a_valid_response(self) -> None:
        for branch in ("main", BRANCH):
            with self.subTest(branch=branch), patch.dict(self.tips, {branch: TREE}):
                self._expect_manual_review()
                self.assertCountEqual(self.confirmed, [BRANCH, "main"])

    def test_equivalent_open_review_from_another_branch_blocks_writes(self) -> None:
        self.alternate = True
        with redirect_stdout(io.StringIO()) as log:
            propose(GitHub(), self.release, self.changes)
            propose(GitHub(), self.release, self.changes)
        self.assertEqual(log.getvalue().count("/pull/73"), 2)
        self.assertEqual(self.writes, [])

    def test_wrong_ref_and_existing_unrelated_branch(self) -> None:
        with patch.dict(os.environ, {"GITHUB_REF": "refs/heads/other"}):
            with self.assertRaisesRegex(EvidenceError, "default ref"):
                propose(GitHub(), self.release, self.changes)
        self.assertEqual(self.writes, [])
        self.branch = True
        self.tree = BASE
        with self.assertRaisesRegex(EvidenceError, "Existing branch"):
            propose(GitHub(), self.release, self.changes)
        self.assertEqual(self.writes, ["/git/trees"])


class StorageReportFixture(unittest.TestCase):
    """Prove a successful filter or an ignored trace cannot satisfy the gate."""

    def test_all_storage_traces_must_execute(self) -> None:
        names = ("storage_contract", "storage_rows", "storage_cache", "storage_schedule")
        tests = [f"test {name} ... ok" for name in names]
        summary = (
            "test result: ok. 4 passed; 0 failed; 0 ignored; "
            "0 measured; 0 filtered out; finished in 0.01s"
        )
        verify_storage_report([*tests, summary])
        verify_storage_report([*tests, "test extra ... ok", summary.replace("4 passed", "5 passed")])
        for missing in tests:
            remaining = [line for line in tests if line != missing]
            with self.subTest(missing=missing), self.assertRaises(EvidenceError):
                verify_storage_report([*remaining, summary.replace("4 passed", "3 passed")])
        for invalid in (
            "",
            summary.replace("4 passed", "0 passed"),
            summary.replace("0 ignored", "1 ignored"),
            summary.replace("0 filtered", "1 filtered"),
            summary.replace("0 failed", "1 failed"),
            summary.replace("4 passed", "5 passed"),
        ):
            with self.subTest(summary=invalid), self.assertRaises(EvidenceError):
                verify_storage_report([*tests, invalid])


class NetworkFixture(unittest.TestCase):
    """Ensure failed lookups cannot be mistaken for an empty eligible set."""

    def test_incomplete_or_unavailable_lookup(self) -> None:
        with patch("farwake_release.HTTPSConnection") as connection:
            response = connection.return_value.getresponse.return_value
            response.__enter__.return_value = response
            response.getheader.return_value = None
            for status in (403, 404, 429, 503):
                response.status = status
                with self.subTest(status=status), self.assertRaises(EvidenceError):
                    latest(GitHub())
            response.status = 200
            response.read.return_value = b"[]"
            response.getheader.return_value = "8"
            with self.assertRaisesRegex(EvidenceError, "Short API response"):
                latest(GitHub())
            self.assertEqual(connection.return_value.close.call_count, 5)


if __name__ == "__main__":
    unittest.main()
