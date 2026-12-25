import datetime
import unittest

import pandas as pd

from src.utils import MIN_SCORED_ROWS, check_fresh, first_unfinished_week, merge_weeks

NOW = datetime.datetime(2026, 12, 24, 9)


def season(fetched, full_weeks, extra_week=None):
    """Full weeks of scored rows, plus one player of a week still being played"""
    weeks = [w for w in full_weeks for _ in range(MIN_SCORED_ROWS)] + ([extra_week] if extra_week else [])
    return pd.DataFrame({"week": weeks, "points": 3.5, "last_updated": fetched})


class ProjectionsTest(unittest.TestCase):
    def test_fails_only_when_data_is_too_old(self):
        fresh = season("2026-12-24T08:00:00", range(1, 16), extra_week=16)
        self.assertEqual(first_unfinished_week(fresh), 16)
        check_fresh(fresh, 16, NOW)
        with self.assertRaisesRegex(SystemExit, "fetched 2026-10-21"):
            check_fresh(season("2026-10-21T14:00:00", range(1, 16), extra_week=16), 16, NOW)
        with self.assertRaisesRegex(SystemExit, "week 16 has no full results"):
            check_fresh(season("2026-12-24T08:00:00", range(1, 16), extra_week=17), 17, NOW)
        with self.assertRaisesRegex(SystemExit, "nothing saved for week 17"):
            check_fresh(fresh, 17, NOW)
        with self.assertRaisesRegex(SystemExit, "week 12 has no full results"):
            check_fresh(season("2026-12-24T08:00:00", [*range(1, 12), 13, 14, 15], extra_week=16), 16, NOW)
        with self.assertRaises(SystemExit):
            check_fresh(pd.DataFrame(), 16, NOW)

    def test_saved_rows_survive_when_espn_returns_nothing_for_them(self):
        saved = pd.DataFrame({"season": 2026, "week": [1, 2, 2], "player_id": [10, 10, 11], "points": [1.0, 2.0, 3.0]})
        fetched = pd.DataFrame({"season": 2026, "week": [2], "player_id": [10], "points": [9.0]})
        merged = merge_weeks(saved, fetched).sort_values(["week", "player_id"])
        self.assertEqual(merged.points.tolist(), [1.0, 9.0, 3.0])
        self.assertEqual(len(merge_weeks(saved, pd.DataFrame())), 3)


if __name__ == "__main__":
    unittest.main()
