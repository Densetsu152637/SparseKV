"""Read published Farwake releases and prove crate identity at the tag commit."""

import base64
import json
import re
import tomllib
from dataclasses import dataclass, field
from datetime import datetime
from http.client import HTTPSConnection
from urllib.parse import quote

UPSTREAM = "Densetsu152637/Farwake-Engine"
REPO = f"/repos/{UPSTREAM}"
GIT = f"https://github.com/{UPSTREAM}"
CRATE = "farwake-ecs"
PAGE_SIZE = 100
MAX_BYTES = 16 * 1024 * 1024
MAX_PAGES = 100
MAX_TAG_DEPTH = 8
Record = dict[str, object]
Precedence = tuple[int, int, int, bool, tuple[tuple[bool, str | int], ...]]
_NUMBER = r"(?:0|[1-9][0-9]*)"
_IDENT = r"[A-Za-z0-9-]+"
_VERSION = re.compile(
    rf"v?({_NUMBER})\.({_NUMBER})\.({_NUMBER})"
    rf"(?:-({_IDENT}(?:\.{_IDENT})*))?(?:\+{_IDENT}(?:\.{_IDENT})*)?"
)


class EvidenceError(ValueError):
    """An incomplete or inconsistent response cannot authorize a change."""


class WriteDenied(PermissionError):
    """The repository token lacks permission for a proposal write."""


def require(condition: bool, message: str) -> None:
    """Reject invalid evidence even under optimized Python."""
    if not condition:
        raise EvidenceError(message)


def record(raw: object) -> Record:
    """Require a JSON object or TOML table at a data boundary."""
    if not isinstance(raw, dict):
        raise EvidenceError("Expected a metadata object")
    return raw


def sha(raw: object) -> str:
    """Require a complete Git object ID."""
    if not isinstance(raw, str) or not re.fullmatch("[0-9a-f]{40}", raw):
        raise EvidenceError("Invalid Git object ID")
    return raw


@dataclass(frozen=True)
class GitHub:
    """Bound API calls to GitHub without following redirects or logging tokens."""

    token: str = field(default="", repr=False)

    def _request(self, path: str, data: Record | None) -> tuple[object, bool]:
        headers = {
            "User-Agent": "SparseKV-Farwake",
            "Accept": "application/vnd.github+json",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if data is not None:
            headers["Content-Type"] = "application/json"
        conn = HTTPSConnection("api.github.com", timeout=30)
        try:
            body = None if data is None else json.dumps(data).encode()
            conn.request("GET" if data is None else "POST", path, body, headers)
            with conn.getresponse() as response:
                status = response.status
                throttled = (
                    response.getheader("Retry-After")
                    or response.getheader("X-RateLimit-Remaining") == "0"
                )
                if status == 429 or (status == 403 and throttled):
                    raise EvidenceError("GitHub rate limit reached. Retry later.")
                if status == 403 and data is not None:
                    raise WriteDenied("GitHub declined the proposal write")
                require(status == (200 if data is None else 201), f"GitHub HTTP {status}")
                payload = response.read(MAX_BYTES + 1)
                size = response.getheader("Content-Length")
                require(len(payload) <= MAX_BYTES, "Oversize API response")
                require(size is None or int(size) == len(payload), "Short API response")
                return json.loads(payload), 'rel="next"' in response.getheader("Link", "")
        finally:
            conn.close()

    def object(self, path: str, data: Record | None = None) -> Record:
        """Read one object, or POST a proposal object when data is supplied."""
        raw, more = self._request(path, data)
        require(not more, "Unexpected paginated object")
        return record(raw)

    def page(self, path: str) -> tuple[list[Record], bool]:
        """Return one page of objects and whether GitHub advertises a successor."""
        raw, more = self._request(path, None)
        if not isinstance(raw, list):
            raise EvidenceError("Expected a GitHub list")
        return [record(item) for item in raw], more


def precedence(tag: str) -> Precedence:
    """Compare SemVer tags numerically, with prereleases below the same final."""
    match = _VERSION.fullmatch(tag)
    if not match:
        raise EvidenceError("Expected a SemVer release tag")
    major, minor, patch, suffix = match.groups()
    parts = suffix.split(".") if suffix else []
    if any(p.isdigit() and len(p) > 1 and p.startswith("0") for p in parts):
        raise EvidenceError("Leading zero in numeric prerelease")
    keys = tuple((not p.isdigit(), int(p) if p.isdigit() else p) for p in parts)
    return int(major), int(minor), int(patch), not parts, keys


def _published(row: Record) -> str | None:
    if row["draft"] is True:
        return None
    require(row["draft"] is False, "Invalid release state")
    name, date = row["tag_name"], row["published_at"]
    if not isinstance(name, str) or not name or not isinstance(date, str):
        raise EvidenceError("Incomplete release metadata")
    require(datetime.fromisoformat(date).tzinfo is not None, "Invalid publication time")
    try:
        precedence(name)
    except EvidenceError:
        return None
    return name


def _candidates(api: GitHub) -> list[str]:
    tags: set[str] = set()
    advertised = False
    for index in range(1, MAX_PAGES + 1):
        rows, more = api.page(f"{REPO}/releases?per_page={PAGE_SIZE}&page={index}")
        require(len(rows) <= PAGE_SIZE, "Oversize release page")
        require(bool(rows) or not (advertised or more), "Missing release page")
        advertised = more
        for row in rows:
            tag = _published(row)
            if tag is not None:
                require(tag not in tags, "Duplicate or shifting release pages")
                tags.add(tag)
        # Probe once more on an exact page boundary even if the Link was absent.
        if not more and len(rows) < PAGE_SIZE:
            return sorted(tags, key=lambda tag: (precedence(tag), tag), reverse=True)
    raise EvidenceError("Incomplete release pagination")


def _commit(api: GitHub, tag: str) -> str:
    ref = api.object(f"{REPO}/git/ref/tags/{quote(tag, safe='')}")
    require(ref["ref"] == f"refs/tags/{tag}", "Wrong tag ref")
    target = record(ref["object"])
    for _ in range(MAX_TAG_DEPTH):
        oid = sha(target["sha"])
        if target["type"] == "commit":
            return oid
        require(target["type"] == "tag", "Tag points outside commit history")
        annotation = api.object(f"{REPO}/git/tags/{oid}")
        require(annotation["sha"] == oid, "Wrong annotated tag object")
        target = record(annotation["object"])
    raise EvidenceError("Too many nested tags")


def _entry(api: GitHub, tree: str, path: str, kind: str) -> str | None:
    # Only a complete parent listing can prove absence. A 404 cannot.
    result = api.object(f"{REPO}/git/trees/{tree}")
    require(result["sha"] == tree and result["truncated"] is False, "Incomplete tree")
    rows = result["tree"]
    if not isinstance(rows, list):
        raise EvidenceError("Expected Git tree entries")
    entries = [record(row) for row in rows]
    require(all(isinstance(e["path"], str) and e["path"] for e in entries), "Bad path")
    found = [e for e in entries if e["path"] == path]
    if not found:
        return None
    require(len(found) == 1 and found[0]["type"] == kind, "Wrong tree entry")
    return sha(found[0]["sha"])


def _manifest(api: GitHub, blob: str) -> Record:
    data = api.object(f"{REPO}/git/blobs/{blob}")
    require(data["sha"] == blob and data["encoding"] == "base64", "Wrong manifest blob")
    encoded = data["content"]
    if not isinstance(encoded, str):
        raise EvidenceError("Missing manifest content")
    raw = base64.b64decode("".join(encoded.splitlines()), validate=True)
    require(len(raw) == data["size"] and not data.get("truncated"), "Short manifest")
    return tomllib.loads(raw.decode())


@dataclass(frozen=True)
class Release:
    """A published tag, its peeled commit and the crate's own Cargo version."""

    tag: str
    commit: str
    version: str

    @property
    def source(self) -> str:
        """Canonical Cargo v4 Git source with its resolved revision."""
        return f"git+{GIT}?tag={quote(self.tag, safe='')}#{self.commit}"


def _version_at(api: GitHub, commit: str) -> str | None:
    metadata = api.object(f"{REPO}/git/commits/{commit}")
    require(metadata["sha"] == commit, "Wrong tag commit")
    root = sha(record(metadata["tree"])["sha"])
    tree = root
    for name, kind in (("crates", "tree"), (CRATE, "tree"), ("Cargo.toml", "blob")):
        child = _entry(api, tree, name, kind)
        if child is None:
            return None
        tree = child
    package = record(_manifest(api, tree)["package"])
    if package["name"] == "engine-ecs":
        return None
    require(package["name"] == CRATE, "Unexpected package at the ECS path")
    version = package["version"]
    if version == {"workspace": True}:
        workspace_blob = _entry(api, root, "Cargo.toml", "blob")
        if workspace_blob is None:
            raise EvidenceError("Missing workspace manifest")
        workspace = record(_manifest(api, workspace_blob)["workspace"])
        version = record(workspace["package"])["version"]
    if not isinstance(version, str) or version.startswith("v"):
        raise EvidenceError("Invalid crate version")
    precedence(version)
    return version


def _inspect(api: GitHub, tag: str) -> Release | None:
    commit = _commit(api, tag)
    version = _version_at(api, commit)
    require(_commit(api, tag) == commit, "Release tag moved during inspection")
    return None if version is None else Release(tag, commit, version)


def latest(api: GitHub, *, stable_only: bool = False) -> Release | None:
    """Select the highest eligible release, optionally in the stable channel."""
    for tag in _candidates(api):
        if stable_only and not precedence(tag)[3]:
            continue
        release = _inspect(api, tag)
        if release is not None:
            return release
    return None


def published(api: GitHub, tag: str) -> Release | None:
    """Recheck a previously imported release without requiring an unrelated bump."""
    precedence(tag)
    row = api.object(f"{REPO}/releases/tags/{quote(tag, safe='')}")
    require(_published(row) == tag, "Tag has no matching published release")
    return _inspect(api, tag)
