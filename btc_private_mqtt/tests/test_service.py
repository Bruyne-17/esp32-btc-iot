import sqlite3
import tempfile
import unittest
from pathlib import Path

from app.service import Candle, init_db, make_payload, parse_kraken_ohlc, predict_next, save_candles


def candles(n=5, start=1200):
    return [Candle(start + i*60, 100+i, 101+i, 99+i, 100+i, 1.0) for i in range(n)]


class TestFeed(unittest.TestCase):
    def test_prediction(self):
        sma, momentum = predict_next(candles())
        self.assertEqual((sma, momentum), (102.0, 105.0))

    def test_missing_minute_rejected(self):
        cs = candles()
        cs[-1] = Candle(1500, 104, 105, 103, 104, 1)
        with self.assertRaises(ValueError):
            predict_next(cs)

    def test_unfinished_candle_filtered(self):
        rows = [[c.ts, str(c.open), str(c.high), str(c.low), str(c.close), "0", str(c.volume), 5]
                for c in candles(3)]
        obj = {"error": [], "result": {"XXBTZUSD": rows, "last": 123}}
        self.assertEqual(len(parse_kraken_ohlc(obj, now=1321)), 2)

    def test_store_and_payload(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = init_db(str(Path(tmp)/"btcusd.db"))
            save_candles(db, candles())
            save_candles(db, candles())
            self.assertEqual(db.execute("SELECT count(*) FROM btc_ohlc_1m").fetchone()[0], 5)
            out = make_payload(db, now=1502)
            self.assertEqual(out["price"], 104.0)
            self.assertEqual(out["prediction_sma5"], 102.0)
            self.assertEqual(out["prediction_momentum3"], 105.0)
            self.assertIsNone(make_payload(db, now=1600))
            db.close()


if __name__ == "__main__":
    unittest.main()
