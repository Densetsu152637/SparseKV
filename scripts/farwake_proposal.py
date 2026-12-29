"""Create one review branch without executing or checking out its contents."""

import os
from collections.abc import Iterator
from urllib.parse import quote

from farwake_release import (
    MAX_PAGES,
    EvidenceError,
    GitHub,
    Record,
    Release,
    WriteDenied,
    record,
    require,
    sha,
)

REPOSITORY = "Densetsu152637/SparseKV"
API = f"/repos/{REPOSITORY}"
BRANCH = "updates/farwake-ecs"
REF = f"refs/heads/{BRANCH}"


def instructions(base: str) -> str:
    """Return permission-independent reproduction steps for the job summary."""
    compare = f"https://github.com/{REPOSITORY}/compare/{quote(base, safe='')}...{BRANCH}"
    return (
        "If writes are restricted, see docs/farwake.md. Check for an existing review "
        f"before recovering on `{BRANCH}` only. If absent, reproduce the import with "
        f"`python3 scripts/farwake.py prepare`. [Review the diff]({compare}) and open "
        f"only a draft with `gh pr create --draft --head {BRANCH} --fill`."
    )


def _ref(api: GitHub, branch: str) -> str:
    ref = api.object(f"{API}/git/ref/heads/{quote(branch, safe='/')}")
    require(ref["ref"] == f"refs/heads/{branch}", "Unexpected branch ref")
    return sha(record(ref["object"])["sha"])


def _items(api: GitHub, path: str) -> Iterator[Record]:
    separator = "&" if "?" in path else "?"
    for index in range(1, MAX_PAGES + 1):
        rows, more = api.page(f"{path}{separator}per_page=100&page={index}")
        require(bool(rows) or (index == 1 and not more), "Incomplete review listing")
        yield from rows
        if not more:
            return
    raise EvidenceError("Too many review pages")


def _existing_pr(api: GitHub, base: str) -> str | None:
    head = f"{REPOSITORY.split('/')[0]}:{BRANCH}"
    pulls, _ = api.page(f"{API}/pulls?state=all&head={quote(head, safe='')}&per_page=1")
    link = f"https://github.com/{REPOSITORY}/pull/"
    if pulls:
        return link + str(int(str(pulls[0]["number"])))
    # A maintainer or fork may already have proposed the import on another
    # branch. Defer to any open adapter manifest review, regardless of title.
    for pull in _items(api, f"{API}/pulls?state=open&base={quote(base, safe='')}"):
        number = int(str(pull["number"]))
        files = _items(api, f"{API}/pulls/{number}/files")
        for count, entry in enumerate(files, 1):
            if entry["filename"] == "adapters/farwake/Cargo.toml":
                return f"{link}{number}"
            require(count < 3000, "PR file listing may be truncated")
    return None


def _ensure_branch(api: GitHub, base: str, tree: str, title: str) -> str:
    refs, more = api.page(f"{API}/git/matching-refs/heads/{BRANCH}")
    require(not more, "Incomplete branch listing")
    existing = [item for item in refs if item["ref"] == REF]
    if existing:
        # A denied PR write may leave a branch. Only resume the exact proposal.
        head = sha(record(existing[0]["object"])["sha"])
        commit = api.object(f"{API}/git/commits/{head}")
        parents = commit["parents"]
        require(
            commit["sha"] == head
            and record(commit["tree"])["sha"] == tree
            and isinstance(parents, list)
            and len(parents) == 1
            and record(parents[0])["sha"] == base,
            "Existing branch differs. Review it manually.",
        )
        return head
    commit = api.object(
        f"{API}/git/commits", {"message": title, "tree": tree, "parents": [base]}
    )
    head = sha(commit["sha"])
    # POST create-ref is atomic and fails if another writer created the ref.
    api.object(f"{API}/git/refs", {"ref": REF, "sha": head})
    return head


def propose(api: GitHub, release: Release, files: dict[str, str]) -> None:
    """Create a draft PR on the current default SHA. Never change an existing ref."""
    base, start = os.environ["DEFAULT_BRANCH"], sha(os.environ["GITHUB_SHA"])
    require(os.environ["GITHUB_REPOSITORY"] == REPOSITORY, "Unexpected repository")
    require(os.environ["GITHUB_REF"] == f"refs/heads/{base}", "Not the default ref")
    require(os.environ["GITHUB_EVENT_NAME"] in {"schedule", "workflow_dispatch"}, "Wrong event")
    require(base != BRANCH and _ref(api, base) == start, "Default branch changed")
    if url := _existing_pr(api, base):
        print(f"Prior review exists at {url}. No branch changes.")
        return
    commit = api.object(f"{API}/git/commits/{start}")
    require(commit["sha"] == start, "Unexpected default commit")
    entries = [
        {"path": path, "mode": "100644", "type": "blob", "content": text}
        for path, text in files.items()
    ]
    title = f"Import released farwake-ecs from {release.tag}"
    try:
        tree = api.object(
            f"{API}/git/trees",
            {"base_tree": sha(record(commit["tree"])["sha"]), "tree": entries},
        )
        head = _ensure_branch(api, start, sha(tree["sha"]), title)
        require(_ref(api, BRANCH) == head and _ref(api, base) == start, "Branch changed")
        result = api.object(
            f"{API}/pulls",
            {
                "head": BRANCH,
                "base": base,
                "draft": True,
                "title": title,
                "body": (
                    f"Verify the published tag at {release.commit} and the adapter smoke test. "
                    "Review upstream terms and approve any pending checks before merging. "
                    "Storage integration remains separate."
                ),
            },
        )
    except WriteDenied:
        print(instructions(base))
        raise
    require(result["draft"] is True, "Expected GitHub to create a draft")
    print(f"Opened draft https://github.com/{REPOSITORY}/pull/{int(str(result['number']))}")
