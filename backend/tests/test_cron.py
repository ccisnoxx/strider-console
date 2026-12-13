import unittest
from datetime import datetime

from strider_console.scheduler.cron import Calendar, InvalidSchedule


class CalendarTests(unittest.TestCase):
    def test_every_minute_across_gap(self):
        times = Calendar("* * * * *", "America/New_York").preview(datetime(2026, 3, 8, 6, 59))
        self.assertEqual(
            times[0], {"local": "2026-03-08T03:00:00-04:00", "utc": "2026-03-08T07:00:00Z"}
        )

    def test_between_two_folds(self):
        calendar = Calendar("*/15 * * * *", "America/New_York")
        for hour, minute in ((5, 45), (6, 5), (6, 59)):
            with self.subTest(hour=hour):
                after = datetime(2026, 11, 1, hour, minute)
                self.assertEqual(next(calendar.after(after)), datetime(2026, 11, 1, 7))

    def test_leap_day(self):
        dates = Calendar("0 0 29 FEB *", "UTC").preview(datetime(2096, 2, 29))
        self.assertEqual(dates[0]["utc"], "2104-02-29T00:00:00Z")

    def test_invalid(self):
        for cron in [
            "@daily",
            "0 0 31 2 *",
            "*/0 * * * *",
            "0 0 * * * *",
            "R * * * *",
            "61 * * * *",
            "0 0 * * FOO",
            "0/0 * * * *",
            None,
        ]:
            with self.subTest(cron=cron), self.assertRaises(InvalidSchedule):
                Calendar(cron, "UTC").preview(datetime(2026, 1, 1))
        for zone in ["UTC+8", "localtime", "Mars/Base", "../UTC", None]:
            with self.subTest(zone=zone), self.assertRaises(InvalidSchedule):
                Calendar("* * * * *", zone)
