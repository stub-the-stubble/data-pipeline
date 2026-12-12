"""Write a compact, non-publishing audit artifact from the committed baseline."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
report = {'commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(), 'states': {}}
for state in ('PB', 'HR'):
    path = ROOT / 'docs/v2' / state / 'historical_data.json'
    dates = json.loads(path.read_text())['total']['dates']
    season = {day: count for day, count in dates.items() if '2026-09-15' <= day <= '2026-11-30'}
    report['states'][state] = {'history_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'reporting_days': len(season), 'season_total': sum(season.values()), 'last_report': max(dates)}
assert report['states']['PB']['reporting_days'] == report['states']['HR']['reporting_days'] == 77
assert report['states']['PB']['season_total'] == 7206
assert report['states']['HR']['season_total'] == 362
Path(sys.argv[1]).write_text(json.dumps(report, indent=2) + '\n')
