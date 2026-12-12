"""Year-round observations, independent of official crop-residue bulletins."""
import argparse
import csv
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import geopandas as gp
import requests
from shapely.geometry import Point
from shapely.prepared import prep

from get_nrsc_data import atomic_write, download_url, validate_source
from utils import get_shp_from_zip

IST = ZoneInfo('Asia/Kolkata')
ROOT = Path(__file__).resolve().parents[1]
FIRMS = 'https://firms.modaps.eosdis.nasa.gov/data/active_fire/noaa-20-viirs-c2/csv/J1_VIIRS_C2_South_Asia_7d.csv'
NRSC = 'https://bhuvan-app1.nrsc.gov.in/2dresources/fire_shape/create_shapefile_v2.php'
STATES = ('PB', 'HR')


def check(condition, message):
    if not condition:
        raise ValueError(message)


def boundaries():
    # Use the same reference geography as the dashboard, never reassign IARI events.
    result = {}
    for state in STATES:
        # Both files already use WGS84 longitude/latitude. Punjab also has
        # heights, which are irrelevant to planar point containment.
        frame = gp.read_file(ROOT / 'geojson/iari-2026' / (state + '.geojson'))
        check(frame.crs.to_epsg() in (4326, 4979), 'Expected WGS84 district coordinates')
        check(frame.geometry.is_valid.all() and len(frame) == 23, 'Invalid district geometry')
        result[state] = [(r.District, prep(r.geometry)) for r in frame.itertuples()]
    return result


def locate(lat, lon, shapes):
    point = Point(lon, lat)
    matches = [(state, district) for state in STATES
               for district, area in shapes[state] if area.contains(point)]
    check(len(matches) <= 1, 'Ambiguous district assignment')
    return matches[0] if matches else (None, None)


def firms_feed(raw, shapes, now):
    rows = csv.DictReader(StringIO(raw.decode('utf-8-sig')), strict=True)
    points, regional, seen = [], set(), set()
    for row in rows:
        check(None not in row and None not in row.values(), 'Incomplete FIRMS record')
        check(row['satellite'] == 'N20' and row['version'] == '2.0NRT', 'Unexpected FIRMS product')
        check(row['confidence'] in ('nominal', 'high', 'low'), 'Unknown FIRMS confidence')
        lat, lon = float(row['latitude']), float(row['longitude'])
        check(-90 <= lat <= 90 and -180 <= lon <= 180, 'Invalid FIRMS coordinates')
        clock = row['acq_time']
        check(len(clock) == 4 and clock.isdigit(), 'Invalid acquisition time')
        utc = datetime.strptime(row['acq_date'] + ' ' + clock, '%Y-%m-%d %H%M')
        observed = utc.replace(tzinfo=timezone.utc).astimezone(IST)
        check(now - timedelta(days=9) <= observed <= now, 'Unexpected FIRMS observation date')
        regional.add(observed)
        if row['confidence'] == 'low' or not (27 <= lat <= 34 and 73 <= lon <= 78):
            continue
        state, district = locate(lat, lon, shapes)
        if not state:
            continue
        key = (observed, lat, lon)
        check(key not in seen, 'Duplicate FIRMS observation')
        seen.add(key)
        points.append((observed, state, dict(lat=lat, lon=lon, district=district,
                      time=observed.strftime('%H:%M'), confidence=row['confidence'])))
    check(regional and max(regional) >= now - timedelta(hours=36), 'Empty or stale FIRMS export')
    through = max(regional)
    # Discard the oldest, truncated edge of the rolling UTC file.
    days = [(through.date() - timedelta(days=i)).isoformat() for i in reversed(range(7))]
    check(min(regional).date().isoformat() < days[0] and
          set(days) <= {t.date().isoformat() for t in regional}, 'Missing regional FIRMS dates')
    result = {day: {state: [] for state in STATES} for day in days}
    for when, state, point in sorted(points, key=lambda p: (p[0], p[2]['lat'], p[2]['lon'])):
        if when.date().isoformat() in result:
            result[when.date().isoformat()][state].append(point)
    return dict(through=through.isoformat(timespec='minutes'), days=result,
                url=FIRMS, sha256=sha256(raw).hexdigest())


def read_modis(path, day, shapes):
    name = get_shp_from_zip(path)
    frame = validate_source(gp.read_file(f'zip://{path.resolve().as_posix()}!{name}'), day)
    check(frame.sat.eq('mod').all(), 'Unexpected NRSC instrument')
    # A positive record is evidence even when observation coverage is unknown.
    # Empty exports and absent crop classifications never imply a reported zero.
    points = []
    selected = frame[frame.state.isin(STATES) & frame.cropmask.eq(1) & (frame.detection_ > 30)]
    for _, row in selected.iterrows():
        state, district = locate(row.lat, row.lon, shapes)
        points.append(dict(state=row.state, lat=row.lat, lon=row.lon,
                           district=district if state == row.state else None))
    return dict(points=points, sha256=sha256(path.read_bytes()).hexdigest())


def fetch_modis(session, path, day):
    page = session.get(NRSC, params={'date': day, 's': 'modis', 'y1': day[:4]}, timeout=15)
    page.raise_for_status()
    archive = session.get(download_url(page.text, page.url), timeout=20)
    archive.raise_for_status()
    path.write_bytes(archive.content)


def refresh(output, evidence, replay=False):
    previous = json.loads(output.read_text()) if output.exists() else {}
    shapes = boundaries()
    now = datetime.now(IST)
    evidence.mkdir(parents=True, exist_ok=True)
    with requests.Session() as session:
        file = evidence / 'firms.csv'
        try:
            if not replay:
                response = session.get(FIRMS, timeout=40)
                response.raise_for_status()
                file.write_bytes(response.content)
            firms = firms_feed(file.read_bytes(), shapes, now)
            check(firms['through'] >= previous.get('firms', {}).get('through', ''),
                  'Refusing older FIRMS snapshot')
        except (requests.RequestException, ValueError, KeyError, csv.Error) as exc:
            if replay or not previous:
                raise
            print(f'::warning::Retaining last validated FIRMS file ({type(exc).__name__})')
            firms = previous['firms']
        modis = dict(previous.get('modis', {}))
        # Review recent completed days again for late arrivals. Backfill up to
        # one month on first run. The first release follows IARI's final date.
        today = now.date()
        first = max(date(2026, 12, 1), today - timedelta(days=30))
        modis = {day: row for day, row in modis.items() if day >= first.isoformat()}
        start = max(first, today - timedelta(days=3)) if previous else first
        for i in range((today - start).days):
            day = (start + timedelta(days=i)).isoformat()
            path = evidence / f'{day}-modis.zip'
            try:
                if not replay:
                    fetch_modis(session, path, day)
                result = read_modis(path, day, shapes)
                # The service regenerates ZIP metadata on every request.
                if result['points'] and result['points'] != modis.get(day, {}).get('points'):
                    modis[day] = result
            except (requests.RequestException, OSError, ValueError) as exc:
                if replay:
                    raise
                print(f'::warning::NRSC MODIS unavailable for {day} ({type(exc).__name__})')
    data = dict(version=1, firms=firms, modis=modis)
    if data != previous:
        atomic_write(output, json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n')
    for day, states in firms['days'].items():
        print(day, {s: len(points) for s, points in states.items()})
    print('NRSC MODIS positive records:', {day: len(row['points']) for day, row in modis.items()})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--evidence', required=True, type=Path)
    parser.add_argument('--replay', action='store_true')
    args = parser.parse_args()
    refresh(args.output, args.evidence, args.replay)
