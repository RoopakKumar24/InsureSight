import sys
import unittest
from pathlib import Path
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import Mock

GENERATOR_DIR = (
    Path(__file__).resolve().parents[2] / "source" / "data_generator"
)
sys.path.insert(0, str(GENERATOR_DIR))

from generate_data import money, random_date, insert_many


class TestDataGenerator(unittest.TestCase):

    def test_money_returns_decimal(self):
        result = money(100, 500)
        self.assertIsInstance(result, Decimal)

    def test_money_stays_within_range(self):
        for _ in range(100):
            result = money(100, 500)
            self.assertGreaterEqual(result, Decimal("100"))
            self.assertLessEqual(result, Decimal("500"))

    def test_random_date_stays_within_range(self):
        start = date(2024, 1, 1)
        end = date(2024, 12, 31)

        for _ in range(100):
            result = random_date(start, end)
            self.assertGreaterEqual(result, start)
            self.assertLessEqual(result, end)

    def test_random_date_same_start_and_end(self):
        expected = date(2025, 1, 1)
        self.assertEqual(random_date(expected, expected), expected)

    def test_insert_many_executes_rows(self):
        cursor = Mock()
        rows = [(1, "A"), (2, "B")]

        insert_many(cursor, "INSERT INTO sample VALUES (%s,%s)", rows)

        cursor.executemany.assert_called_once_with(
            "INSERT INTO sample VALUES (%s,%s)", rows
        )

    def test_insert_many_skips_empty_rows(self):
        cursor = Mock()

        insert_many(cursor, "INSERT INTO sample VALUES (%s,%s)", [])

        cursor.executemany.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
