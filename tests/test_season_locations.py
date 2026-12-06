import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'v2'))
from season_locations import season_payload


class SeasonLocationsTests(unittest.TestCase):
    def test_missing_days_zeros_and_source_records_remain_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'PB'
            root.mkdir()
            dates = {'2026-09-15': 0, '2026-09-17': 1}
            history = {'total': {'dates': dates}, 'districts': {'A': {'dates': dates}}}
            (root/'historical_data.json').write_text(json.dumps(history))
            for day, total in dates.items():
                daily = {'total': total, 'districts': {'A': total},
                         'source': {'series': 'iari-creams-paddy-v1', 'method': 'wfs-events'},
                         'locations': [{'event_id': 'publisher-id', 'district': 'A', 'sat': 'MODIS'}] if total else []}
                (root/(day+'.json')).write_text(json.dumps(daily))
            policy = {'year': 2026, 'season_start': '2026-09-15', 'season_end': '2026-11-30'}
            result = season_payload(directory, 'PB', policy)
            self.assertEqual(result['coverage']['reported_days'], 2)
            self.assertEqual(result['coverage']['expected_days'], 77)
            self.assertIn('2026-09-16', result['coverage']['missing_dates'])
            self.assertNotIn('2026-09-15', result['coverage']['missing_dates'])
            self.assertEqual(result['days']['2026-09-15']['locations'], [])
            self.assertEqual(result['days']['2026-09-17']['locations'][0]['sat'], 'MODIS')
            (root/'2026-09-17.json').unlink()
            with self.assertRaises(FileNotFoundError):
                season_payload(directory, 'PB', policy)
