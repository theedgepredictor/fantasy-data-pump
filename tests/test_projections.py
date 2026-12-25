import datetime
import unittest

import pandas as pd

from src.utils import check_fresh, last_week_with_points

NOW = datetime.datetime(2026, 12, 24, 9)


def rows(fetched):
    return pd.DataFrame({"week": [14, 15, 16], "points": [3.5, 7.0, None], "last_updated": [fetched] * 3})


class FreshnessTest(unittest.TestCase):
    def test_fails_only_when_data_is_too_old(self):
        fresh = rows("2026-12-24T08:00:00")
        self.assertEqual(last_week_with_points(fresh), 15)
        check_fresh(fresh, 16, NOW)
        with self.assertRaisesRegex(SystemExit, "fetched 2026-10-21"):
            check_fresh(rows("2026-10-21T14:00:00"), 16, NOW)
        with self.assertRaisesRegex(SystemExit, "results stop at week 15"):
            check_fresh(fresh, 17, NOW)
        with self.assertRaises(SystemExit):
            check_fresh(pd.DataFrame(), 16, NOW)


if __name__ == "__main__":
    unittest.main()
