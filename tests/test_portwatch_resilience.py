import unittest
from unittest.mock import patch, MagicMock
from datetime import date
import httpx
from scripts import fetch_portwatch_ports as pw

class PortWatchTests(unittest.TestCase):
    def setUp(self):
        pw.NEXT_REQUEST = 0
        pw.RETRIES = 0

    def test_http_429(self):
        self.check_retry(httpx.Response(429, headers={"Retry-After": "60"}, json={}))

    def test_json_429(self):
        self.check_retry(httpx.Response(200, json={"error": {"code": 429, "message": "Retry after 60 seconds"}}))

    def check_retry(self, response):
        client = MagicMock()
        client.get.side_effect = [response, httpx.Response(200, json={"features": []}, request=httpx.Request("GET", "https://example.com"))]
        with patch.object(pw.time, "sleep") as sleep:
            self.assertEqual(pw.request_json(client, "https://example.com", {}), {"features": []})
        self.assertEqual(pw.RETRIES, 1)
        self.assertTrue(any(c.args[0] >= 65 for c in sleep.call_args_list))

    def test_retry_exhaustion(self):
        client = MagicMock()
        client.get.return_value = httpx.Response(429, json={})
        with patch.object(pw.time, "sleep"), self.assertRaises(RuntimeError):
            pw.request_json(client, "https://example.com", {})
        self.assertEqual(client.get.call_count, pw.MAX_RETRIES + 1)

    def test_mapping(self):
        row = {"portid": "port664", "LOCODE": "USLAX", "portname": "Los Angeles"}
        ids, codes = pw.build_catalog_indexes([row])
        self.assertIsNone(pw.resolve_port({"port_code": "USLGB"}, [row], ids, codes, {"USLGB": "port664"}))
        self.assertEqual(pw.resolve_port({"port_code": "USLAX"}, [row], ids, codes, {})["portwatch_portid"], "port664")
        ids, codes = pw.build_catalog_indexes([row, dict(row, portid="other")])
        self.assertIsNone(pw.resolve_port({"port_code": "USLAX"}, [], ids, codes, {}))

    def test_partial_failure_and_incremental(self):
        db = MagicMock()
        db.table.return_value.select.return_value.eq.return_value.gte.return_value.order.return_value.range.return_value.execute.return_value.data = [
            {"recorded_date": date.today().isoformat(), "portwatch_portid": "p2"}
        ]
        snapshots = [{"port_code": "A"}, {"port_code": "B"}]
        mappings = [pw.make_map_row(snapshot, {"portid": pid, "portname": snapshot["port_code"], "LOCODE": snapshot["port_code"]}, "locode", 1.0, None) for snapshot, pid in zip(snapshots, ("p1", "p2"))]
        item = {"recorded_date": date.today().isoformat(), "port_code": "B", "portwatch_portid": "p2"}
        with patch.object(pw, "get_supabase", return_value=db), patch.object(pw, "fetch_snapshot_ports", return_value=snapshots), patch.object(pw, "fetch_catalog", return_value=[]), patch.object(pw, "resolve_port", side_effect=mappings), patch.object(pw, "fetch_daily_for_port", return_value=[item.copy(), item.copy()]) as fetch, patch.object(pw, "upsert_chunks") as upsert, patch.object(pw, "fetch_stored_daily", return_value={}), patch.object(pw, "update_snapshot_indices"):
            with self.assertRaises(SystemExit):
                pw.main()
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual((date.today() - fetch.call_args.args[3]).days, 6)
        daily = [c for c in upsert.call_args_list if c.args[1] == "portwatch_port_daily"]
        self.assertEqual(len(daily), 1)
        self.assertEqual(len(daily[0].args[2]), 1)

if __name__ == "__main__":
    unittest.main()
