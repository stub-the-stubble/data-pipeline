"""Build compact season location files from the committed, validated daily API.

These are derived deployment files. Every reported zero, daily source descriptor
and observation is preserved; an absent report never becomes an empty day.
"""
import argparse
import json
from pathlib import Path

from iari_import import read_json, validate_output
from iari_source import STATES, SERIES, days_through, require


def season_payload(baseline, state, policy):
    root = Path(baseline) / state
    history = read_json(root / 'historical_data.json')
    dates = days_through(policy['season_end'])
    require(dates[0] == policy['season_start'], 'Unsupported season start')
    days = {}
    for day in dates:
        if day not in history['total']['dates']:
            continue
        daily = read_json(root / (day + '.json'))
        require(daily.get('source', {}).get('series') == SERIES, 'Unexpected season source')
        validate_output(daily, history, day)
        days[day] = daily
    return {'version': 1, 'state': state,
            'season': {'year': policy['year'], 'crop': 'paddy', 'start': dates[0], 'end': dates[-1]},
            'coverage': {'reported_days': len(days), 'expected_days': len(dates),
                         'through': max(days, default=None),
                         'missing_dates': [day for day in dates if day not in days]},
            'days': days}


def build(baseline, output, policy):
    # Prepare both states before writing either output.
    payloads = {state: season_payload(baseline, state, policy) for state in STATES}
    for state, payload in payloads.items():
        target = Path(output) / state / 'seasons' / f"{policy['year']}-paddy.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False)+'\n', encoding='utf-8')
    return {state: payload['coverage'] for state, payload in payloads.items()}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    policy = read_json(Path(__file__).resolve().parents[1] / 'data/iari/policy.json')
    print(json.dumps(build(args.baseline, args.output, policy), indent=2))
