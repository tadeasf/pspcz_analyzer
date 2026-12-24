"""Find the steno sub-pages of votes the agenda item's own page range does not reach.

The index and the day pages link an item to where its speakers start, so a vote after a
long pause, on another day or on a page without a speaker is missed. The open data say
which votes belong to the item, and both vote numbers and page numbers grow through a
sitting, so the page of a vote can be searched for.
"""

import re
from collections.abc import Callable, Iterable

_VOTE_ANCHOR_RE = re.compile(r'hlasy\.sqw\?G=\d+"[^>]*\bid="h(\d+)"', re.IGNORECASE)


def votes_on(html: str) -> set[int]:
    """Numbers of the votes announced (or linked) on a steno sub-page."""
    return {int(n) for n in _VOTE_ANCHOR_RE.findall(html)}


def _page_of_vote(vote: int, first: int, last: int, page: Callable[[int], str]) -> int | None:
    """Number of the sub-page a vote is announced on (binary search).

    Args:
        vote: Vote number in the sitting.
        first: First sub-page to look at.
        last: Last sub-page to look at.
        page: Returns the HTML of a sub-page ("" when it does not exist).
    """
    while first <= last:
        middle = (first + last) // 2
        # speeches fill many pages without a vote; the highest number decides, because a
        # page may also link to an older vote
        at = next((n for n in range(middle, last + 1) if votes_on(page(n))), None)
        if at is None:
            last = middle - 1
            continue
        found = votes_on(page(at))
        if vote in found:
            return at
        if max(found) < vote:
            first = at + 1
        else:
            last = middle - 1
    return None


def pages_of_missing_votes(
    have: Iterable[str], own_votes: Iterable[int], first: int, last: int, page: Callable[[int], str]
) -> set[int]:
    """Sub-pages to add so that every vote of an agenda item is in its steno text.

    Args:
        have: HTML of the sub-pages already collected for the item.
        own_votes: Vote numbers that officially belong to the item.
        first: First sub-page of the sitting.
        last: Last sub-page of the sitting.
        page: Returns the HTML of a sub-page ("" when it does not exist).

    Returns:
        Numbers of the pages with the missing votes, each with the page before it, where the
        rapporteur may have started to introduce the vote.
    """
    known = set[int]().union(*(votes_on(html) for html in have))
    out: set[int] = set()
    for vote in sorted(set(own_votes) - known):
        if vote in known:
            continue
        at = _page_of_vote(vote, first, last, page)
        if at is not None:
            known |= votes_on(page(at))
            out |= {max(at - 1, first), at}
    return out
