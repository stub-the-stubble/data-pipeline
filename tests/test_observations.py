import json
from datetime import datetime, timedelta
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import geopandas as gp
from shapely.geometry import Point

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "v2"))
import observations as obs


class ObservationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.shapes = obs.boundaries()
        cls.now = datetime(2026, 12, 13, 1, tzinfo=obs.IST)
        cls.header = 'latitude,longitude,acq_date,acq_time,satellite,confidence,version'
        cls.rows = [f'12,76,2026-12-{i:02d},1100,N20,nominal,2.0NRT' for i in range(5, 13)]

    def parse(self, rows):
        raw = ('\n'.join([self.header] + rows) + '\n').encode()
        return obs.firms_feed(raw, self.shapes, self.now)

    def test_local_midnight_confidence_and_state_assignment(self):
        result = self.parse(self.rows + [
            '30.345,74.893,2026-12-11,1850,N20,high,2.0NRT',
            '30.011,76.871,2026-12-11,1810,N20,nominal,2.0NRT',
            '30.011,76.871,2026-12-11,1830,N20,low,2.0NRT',
        ])
        self.assertEqual(len(result['days']), 7)
        self.assertEqual(result['days']['2026-12-12']['PB'][0]['time'], '00:20')
        self.assertEqual(result['days']['2026-12-11']['HR'][0]['time'], '23:40')
        self.assertFalse(result['days']['2026-12-12']['HR'])
        self.assertNotIn('2026-12-05', result['days'])

    def test_incomplete_wrong_or_duplicate_product_is_not_a_zero_report(self):
        point = '30.345,74.893,2026-12-12,0850,N20,high,2.0NRT'
        for rows in [[], self.rows[:-2], self.rows[:3] + self.rows[4:], self.rows + [point, point],
                     self.rows + [point.replace('N20', 'N21')], self.rows + [point.replace('0850','3162')],
                     self.rows + [point.replace('12-12','12-14')], self.rows + [point.replace('high','unknown')],
                     self.rows + [point.replace('30.345', 'nan')]]:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.parse(rows)

    def test_crop_mask_and_detection_threshold(self):
        frame = gp.GeoDataFrame(
            dict(state=['HR']*3, sat=['mod']*3, detection_=[66, 30, 95], cropmask=[1, 1, None],
                 lat=[30.011]*3, lon=[76.871]*3, acqdate=['2026-12-03']*3),
            geometry=[Point(76.871, 30.011)]*3, crs=4326)
        with patch.object(obs, 'get_shp_from_zip', return_value='fires.shp'), \
             patch.object(gp, 'read_file', return_value=frame):
            result = obs.read_modis(Path(__file__), '2026-12-03', self.shapes)
        self.assertEqual(len(result['points']), 1)
        self.assertEqual(result['points'][0]['state'], 'HR')

    def test_published_points_are_separate_and_reconcile_with_boundaries(self):
        data = json.loads((obs.ROOT / 'docs/v2/observations.json').read_text())
        self.assertEqual(data['version'], 1)
        days = data['firms']['days']
        last = datetime.fromisoformat(data['firms']['through']).date()
        self.assertEqual(set(days), {(last - timedelta(days=i)).isoformat() for i in range(7)})
        for states in days.values():
            self.assertEqual(set(states), set(obs.STATES))
            for state, points in states.items():
                for p in points:
                    self.assertIn(p['confidence'], ['nominal', 'high'])
                    self.assertEqual(obs.locate(p['lat'], p['lon'], self.shapes), (state, p['district']))
        for day, record in data['modis'].items():
            self.assertGreater(day, '2026-11-30')
            self.assertTrue(record['points'])
