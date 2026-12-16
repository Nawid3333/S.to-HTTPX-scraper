"""The decisions themselves: which answer opens which gate, and what gets removed.

Most suites mock the approval prompts away to test what happens *after* a
decision. That left the prompts untested, and they are where a wrong mapping
would do the most damage: one mixed-up key and an answer of "n" to deleting
episodes becomes a yes. The same goes for the catalogue parse, which decides
what a new-only scrape treats as new, and for the prompts that delete entries.
"""

from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import main
from src import index_manager as im
from src.scraper import SToScraper
from tests._support import FakeResponse, captured_output, series, write_index

ALL_GATES = (
    "new_series",
    "new_episodes",
    "watched",
    "unwatched",
    "subscribe",
    "unsubscribe",
    "watchlist_add",
    "watchlist_remove",
    "title_ger",
    "title_eng",
    "episode_remove",
    "season_remove",
)

# change category -> (sample entry, words from its prompt, gate it opens)
CATEGORIES = {
    "new_episodes": (("A", "Season 1", 1), "Add these new episodes", "new_episodes"),
    "newly_watched": (("A", "Season 1", 1), "marked as WATCHED", "watched"),
    "newly_unwatched": (("A", "Season 1", 1), "marked as UNWATCHED", "unwatched"),
    "newly_subscribed": ("A", "subscription/watchlist", "subscribe"),
    "newly_unsubscribed": ("A", "subscription/watchlist", "unsubscribe"),
    "watchlist_added": ("A", "subscription/watchlist", "watchlist_add"),
    "watchlist_removed": ("A", "subscription/watchlist", "watchlist_remove"),
    "title_ger_changed": (("A", "Alt", "Neu"), "German title", "title_ger"),
    "title_eng_changed": (("A", "Old", "New"), "English title", "title_eng"),
    "removed_episodes": (("A", "Season 1", 1), "DELETE these episodes", "episode_remove"),
    "removed_seasons": (("A", "Season 1"), "DELETE these whole seasons", "season_remove"),
}


def _changes(*present):
    changes = {category: [] for category in CATEGORIES}
    for category in present:
        changes[category] = [CATEGORIES[category][0]]
    return changes


class _Answers:
    """Answer "y" to prompts containing any of *yes_to*, and *default* otherwise."""

    def __init__(self, *yes_to, default="n"):
        self.yes_to = yes_to
        self.default = default
        self.asked: list[str] = []

    def __call__(self, prompt=""):
        self.asked.append(prompt)
        return "y" if any(words in prompt for words in self.yes_to) else self.default


def _confirm(changes, answers):
    with mock.patch("builtins.input", answers), captured_output():
        return im._prompt_change_confirmations(changes, {"A": series("A")})


class ChangeConfirmationTests(unittest.TestCase):
    def test_yes_opens_exactly_its_own_gate(self):
        for category, (_sample, words, gate) in CATEGORIES.items():
            with self.subTest(category):
                allowed = _confirm(_changes(category), _Answers(words))
                self.assertTrue(allowed[gate])
                self.assertEqual([g for g in ALL_GATES if allowed[g]], [gate])

    def test_anything_but_yes_keeps_every_gate_closed(self):
        # "j" is the German yes; it is not accepted, and that is the safe way
        # round -- a refused change is simply offered again next scrape.
        for answer in ("", "n", "no", "j", "ja", "yes please"):
            with self.subTest(answer=answer):
                allowed = _confirm(_changes(*CATEGORIES), _Answers(default=answer))
                self.assertEqual([g for g in ALL_GATES if allowed[g]], [])

    def test_the_shared_subscription_answer_opens_only_the_directions_present(self):
        allowed = _confirm(_changes("newly_subscribed"), _Answers("subscription/watchlist"))
        self.assertTrue(allowed["subscribe"])
        self.assertFalse(allowed["unsubscribe"] or allowed["watchlist_add"] or allowed["watchlist_remove"])

    def test_new_series_are_not_a_category_here(self):
        """They are settled on the site-changes screen before the diff; were one
        to reach these prompts anyway, it stays out of the index."""
        changes = _changes()
        changes["new_series"] = ["A"]
        answers = _Answers(default="y")
        allowed = _confirm(changes, answers)
        self.assertEqual(answers.asked, [])
        self.assertFalse(allowed["new_series"])


def _index_with(*entries):
    path = write_index(list(entries))
    return path, im.IndexManager(path)


def _titles_on_disk(path):
    with open(path, encoding="utf-8") as f:
        return sorted(e["title"] for e in json.load(f))


class DuplicateSlugPromptTests(unittest.TestCase):
    """main._remove_duplicate_index_entries deletes; only what the user picked may go."""

    def setUp(self):
        self.path, self.manager = _index_with(
            series("Old Name", slug="shared", watched=5),
            series("New Name", slug="shared"),
            series("Other", slug="other", watched=2),
        )

    def _resolve(self, *answers):
        _slugs, duplicates, _missing = main._collect_index_slugs(self.manager)
        with mock.patch("builtins.input", side_effect=list(answers)), captured_output():
            main._remove_duplicate_index_entries(self.manager, duplicates)

    def test_keeping_one_copy_removes_only_its_siblings(self):
        self._resolve("2")  # listed alphabetically: 1 = New Name, 2 = Old Name
        self.assertEqual(_titles_on_disk(self.path), ["Old Name", "Other"])

    def test_delete_all_removes_every_copy_of_that_slug_only(self):
        self._resolve("d")
        self.assertEqual(_titles_on_disk(self.path), ["Other"])

    def test_skip_and_abort_keep_every_copy(self):
        for answer in ("s", "a"):
            with self.subTest(answer=answer):
                self._resolve(answer)
                self.assertEqual(_titles_on_disk(self.path), ["New Name", "Old Name", "Other"])

    def test_a_wrong_answer_is_asked_again_and_the_next_one_counts(self):
        # "1-2" is how the old hint "(1-2, ...)" was once read. It, Enter and
        # anything unlisted used to skip the slug; they are asked again now.
        for wrong in ("", "3", "0", "x", "1-2", "D1"):
            with self.subTest(wrong=wrong):
                self.setUp()
                self._resolve(wrong, "2")
                self.assertEqual(_titles_on_disk(self.path), ["Old Name", "Other"])

    def test_abort_stops_before_later_slugs(self):
        path, manager = _index_with(
            series("A1", slug="a"), series("A2", slug="a"), series("B1", slug="b"), series("B2", slug="b")
        )
        _slugs, duplicates, _missing = main._collect_index_slugs(manager)
        with mock.patch("builtins.input", side_effect=["a", "1"]), captured_output():
            main._remove_duplicate_index_entries(manager, duplicates)
        self.assertEqual(_titles_on_disk(path), ["A1", "A2", "B1", "B2"])


CATALOGUE = """<html><body><form action="/logout"></form><ul>
<li class="series-item" data-search="Wäldern, Wäldern The Missing Girl"><a href="/serie/waldern">Wäldern</a></li>
<li class="series-item"><a href="/serie/wldern">Wäldern</a></li>
<li class="series-item"><a href="/serie/25%20Years%20of%20You">25 Years of You</a></li>
<li class="series-item"><a href="/serie/25%20years%20of%20you">25 Years of You</a></li>
<li><a href="/serie/neue-serien">Neue Serien</a></li>
<li><a href="/serie/dark/staffel-1">Dark Staffel 1</a></li>
</ul></body></html>"""


def _parse_catalogue(html):
    scraper = SToScraper()

    async def fake_get(client, url, *args, **kwargs):
        return FakeResponse(200, html)

    scraper._get = fake_get  # type: ignore[method-assign]
    return asyncio.run(scraper._get_all_series(object()))  # type: ignore[arg-type]


class CatalogueParseTests(unittest.TestCase):
    """_get_all_series decides what a new-only scrape treats as new."""

    def setUp(self):
        self.catalogue = _parse_catalogue(CATALOGUE)
        self.links = [s["link"] for s in self.catalogue]

    def test_two_series_sharing_a_title_are_both_listed(self):
        self.assertIn("/serie/waldern", self.links)
        self.assertIn("/serie/wldern", self.links)

    def test_one_series_spelled_two_ways_is_listed_once(self):
        self.assertEqual([link for link in self.links if "25" in link], ["/serie/25%20Years%20of%20You"])

    def test_navigation_links_and_season_pages_are_not_series(self):
        self.assertEqual(len(self.catalogue), 3)

    def test_alternative_titles_come_from_the_search_attribute(self):
        waldern = next(s for s in self.catalogue if s["link"] == "/serie/waldern")
        self.assertEqual(waldern.get("alt_titles"), ["The Missing Girl"])

    def test_a_logged_out_page_is_refused_rather_than_read_as_empty(self):
        with self.assertRaises(RuntimeError):
            _parse_catalogue(CATALOGUE.replace('<form action="/logout"></form>', ""))


ALLOW_ALL = dict.fromkeys(ALL_GATES, True)


class MergeGuardTests(unittest.TestCase):
    """Values a failed scrape leaves behind must never overwrite stored ones."""

    def test_a_new_series_with_unknown_subscription_state_is_not_added(self):
        new = series("New", slug="new", subscribed=None, watchlist=False)
        merged = im._build_merged_data({}, {"New": new}, ALLOW_ALL)
        self.assertEqual(merged, {})

    def test_unknown_state_on_a_known_series_keeps_the_stored_value(self):
        old = series("Known", slug="known", subscribed=True, watchlist=True)
        new = series("Known", slug="known", subscribed=None, watchlist=None)
        merged = im._build_merged_data({"Known": old}, {"Known": new}, ALLOW_ALL)
        self.assertTrue(merged["Known"]["subscribed"])
        self.assertTrue(merged["Known"]["watchlist"])

    def test_an_unsafe_url_is_not_stored_over_a_good_one(self):
        old = series("Known", slug="known")
        new = series("Known", slug="known")
        new["url"] = "javascript:alert(1)"
        merged = im._build_merged_data({"Known": old}, {"Known": new}, ALLOW_ALL)
        self.assertEqual(merged["Known"]["url"], old["url"])

    def test_an_episode_with_unknown_watch_state_is_dropped_from_a_new_season(self):
        old = series("Known", slug="known", seasons=1)
        new = series("Known", slug="known", seasons=2)
        new["seasons"][1]["episodes"][0]["watched"] = None
        merged = im._build_merged_data({"Known": old}, {"Known": new}, ALLOW_ALL)
        second = merged["Known"]["seasons"][1]
        self.assertEqual(len(second["episodes"]), 11)
        self.assertEqual(second["total_episodes"], 11)


class IgnoredEpisodeZeroTests(unittest.TestCase):
    """Episode 0 of an ignored season leaves the index only on its own yes.

    The ignore list makes the scraper drop episode 0, so the index's old
    episode 0 showed up under "DELETE these episodes?" -- and answering n
    there did not keep it: the merge deleted it anyway. Its own question
    used to appear only when nothing else had changed.
    """

    @staticmethod
    def _entry(*, ignored, numbers, watched=(1,)):
        # Episode 1 watched on both sides keeps the watched-state prompts out,
        # so the prompts in the save tests are exactly the ones named there.
        entry = series("Show", slug="show", seasons=1)
        season = entry["seasons"][0]
        season["episodes"] = [{"number": n, "watched": n in watched} for n in numbers]
        if ignored:
            season["ignored_episode_0"] = True
        im.sync_season_counts(season)
        total, seen = im.get_episode_counts(entry)
        entry.update(total_episodes=total, watched_episodes=seen, unwatched_episodes=total - seen)
        return entry

    def setUp(self):
        self.old = {"Show": self._entry(ignored=False, numbers=(0, 1))}
        self.new = {"Show": self._entry(ignored=True, numbers=(1, 2))}

    @staticmethod
    def _numbers(merged):
        return [ep["number"] for ep in merged["Show"]["seasons"][0]["episodes"]]

    def test_it_is_not_listed_as_an_episode_removal(self):
        changes = im.detect_changes(self.old, self.new)
        self.assertEqual(changes["removed_episodes"], [])

    def test_declining_keeps_it_even_when_removals_were_approved(self):
        merged = im._build_merged_data(self.old, self.new, {**ALLOW_ALL, "ignore_episode_0": False})
        self.assertEqual(self._numbers(merged), [0, 1, 2])
        self.assertNotIn("ignored_episode_0", merged["Show"]["seasons"][0])

    def test_approving_removes_it_and_flags_the_season(self):
        merged = im._build_merged_data(self.old, self.new, {**ALLOW_ALL, "ignore_episode_0": True})
        self.assertEqual(self._numbers(merged), [1, 2])
        self.assertTrue(merged["Show"]["seasons"][0]["ignored_episode_0"])

    def test_declining_also_keeps_a_flag_the_scrape_dropped(self):
        old = {"Show": self._entry(ignored=True, numbers=(1,))}
        new = {"Show": self._entry(ignored=False, numbers=(1,))}
        merged = im._build_merged_data(old, new, {**ALLOW_ALL, "ignore_episode_0": False})
        self.assertTrue(merged["Show"]["seasons"][0]["ignored_episode_0"])

    def _save(self, answers):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_index([self.old["Show"]], tmp)
            manager = im.IndexManager(path)
            with mock.patch("builtins.input", side_effect=answers) as feeder, captured_output() as out:
                result = im.confirm_and_save_changes([self.new["Show"]], "test", manager)
            on_disk = json.loads(Path(path).read_text(encoding="utf-8"))
        return result, on_disk[0]["seasons"][0], out.getvalue(), feeder.call_count

    def test_n_to_its_own_question_keeps_it_through_a_save(self):
        """The repro: other changes saved, episode 0 answered n -- it stays."""
        # Add the new episode 2: y. Episode 0 changes: n. Save: y.
        result, season, printed, asked = self._save(["y", "n", "y"])
        self.assertTrue(result)
        self.assertEqual([ep["number"] for ep in season["episodes"]], [0, 1, 2])
        self.assertIn("episode 0 change", printed)
        self.assertEqual(asked, 3)

    def test_y_to_its_own_question_applies_it_with_the_save(self):
        result, season, _printed, _asked = self._save(["y", "y", "y"])
        self.assertTrue(result)
        self.assertEqual([ep["number"] for ep in season["episodes"]], [1, 2])
        self.assertTrue(season["ignored_episode_0"])


if __name__ == "__main__":
    unittest.main()
