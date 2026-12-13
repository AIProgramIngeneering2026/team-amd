import unittest
from datetime import datetime, timezone

from api.hapi_policy import retry_delay


class TestRetryDelay(unittest.TestCase):
    NOW = datetime(2015, 10, 21, 7, 28, tzinfo=timezone.utc)

    def delay(self, header, remaining=4.0, now=NOW):
        return retry_delay(header, remaining=remaining, now=now)

    def test_delay_seconds_default_and_strict_budget_boundary(self):
        self.assertEqual(self.delay(None), 0.250)
        self.assertEqual(self.delay(" 02\t"), 2.0)
        self.assertEqual(self.delay("0", remaining=0.125), 0.0)
        self.assertIsNone(self.delay("0", remaining=0))
        self.assertIsNone(self.delay(None, remaining=0.250))
        self.assertIsNone(self.delay("4"))
        self.assertIsNone(self.delay("9" * 5000))

    def test_accepts_all_http_date_forms_and_past_date(self):
        for date in ("Wed, 21 Oct 2015 07:28:02 GMT", "Wednesday, 21-Oct-15 07:28:02 GMT",
                     "Wed Oct 21 07:28:02 2015"):
            with self.subTest(date=date):
                self.assertEqual(self.delay(date), 2.0)
                self.assertIsNone(self.delay(date, remaining=2.0))
        self.assertEqual(self.delay("Wed, 21 Oct 2015 07:27:59 GMT"), 0.0)
        self.assertEqual(self.delay("Sun Nov  6 08:49:37 1994"), 0.0)

    def test_rfc850_year_rollover_and_leap_second(self):
        recent = datetime(2069, 10, 21, 7, 28, tzinfo=timezone.utc)
        self.assertEqual(self.delay("Monday, 21-Oct-69 07:28:02 GMT", now=recent), 2.0)
        self.assertEqual(self.delay("Tuesday, 21-Oct-69 07:28:02 GMT"), 0.0)
        # 2019 is more than 50 years ahead of this UTC instant.
        before_cutoff = datetime(1969, 10, 21, 7, 28, tzinfo=timezone.utc)
        self.assertEqual(self.delay("Tuesday, 21-Oct-19 07:28:02 GMT", now=before_cutoff), 0.0)
        leap = datetime(2016, 12, 31, 23, 59, 59, tzinfo=timezone.utc)
        self.assertEqual(self.delay("Sat, 31 Dec 2016 23:59:60 GMT", now=leap), 1.0)

    def test_invalid_header_prevents_retry_instead_of_using_default(self):
        samples = (
            "", " ", "-1", "+1", "1.5", "1e1", "①", "1, 2", "NaN", "1\n",
            "Wed, 21 Oct 2015 07:28:02 UTC", "Wed, 21 Oct 2015 07:28:02 GMT extra",
            "Wed, 21 Oct 2015 07:28:02 GMT, 2", "Wed, 32 Oct 2015 07:28:02 GMT",
            "Wed, 21 Oct 2015 07:28:60 GMT", "Mon, 21 Oct 2015 07:28:02 GMT",
            "Fri, 31 Dec 9999 23:59:60 GMT",
        )
        for header in samples:
            with self.subTest(header=header):
                self.assertIsNone(self.delay(header))
