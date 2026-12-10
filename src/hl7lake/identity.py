"""Patient identity resolution at read time.

Merges (A40) and unlinks (A37) are kept as immutable facts and resolved when a view is built,
never applied destructively at write time. So a late merge restates history, an erroneous merge
can be reversed by a later A37 without losing which MRN each record was filed under, and the
answer depends only on the set of identity facts known as of the requested times.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def active_links(facts: Iterable[dict[str, Any]], valid_at: int | None = None) -> dict[str, str]:
    """prior MRN -> survivor MRN for merges that are in force at ``valid_at``.

    For each unordered pair only the latest fact (by event time, then id) counts, so
    merge -> unlink -> merge sequences resolve deterministically in any arrival order.
    """
    latest: dict[frozenset, dict[str, Any]] = {}
    for f in facts:
        if valid_at is not None and f["event_ts"] > valid_at:
            continue
        pair = frozenset((f["src_mrn"], f["other_mrn"]))
        if len(pair) < 2:
            continue
        cur = latest.get(pair)
        if cur is None or (f["event_ts"], f["event_id"]) > (cur["event_ts"], cur["event_id"]):
            latest[pair] = f
    links: dict[str, tuple[str, tuple]] = {}
    for f in latest.values():
        if f["kind"] != "merge":
            continue
        prior, survivor, order = f["other_mrn"], f["src_mrn"], (f["event_ts"], f["event_id"])
        if prior not in links or order > links[prior][1]:
            links[prior] = (survivor, order)  # a prior merged twice follows its latest merge
    return {p: s for p, (s, _) in links.items()}


def resolver(links: dict[str, str]):
    """Return mrn -> surviving mrn, following chains; a cycle resolves to its smallest member."""
    cache: dict[str, str] = {}

    def resolve(mrn: str) -> str:
        if mrn in cache:
            return cache[mrn]
        path, seen, cur = [], set(), mrn
        while cur in links and cur not in seen:
            seen.add(cur)
            path.append(cur)
            cur = links[cur]
        root = min(seen | {cur}) if cur in seen else cur
        for m in path:
            cache[m] = root
        cache[mrn] = root
        return root

    return resolve
