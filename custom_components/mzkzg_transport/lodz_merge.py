"""Merge departures by exact journey and platform identity, then time."""
from datetime import datetime, timezone
import re

def _timestamp(value):
    try:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()
    except (ValueError, TypeError, OverflowError):
        return float('inf')

def merge_departures(sources, limit=100, options=None):
    options = options or {}
    routes = {x.upper() for x in re.split(r'[,;\s]+', str(options.get('filter_routes') or '')) if x}
    destinations = [x.strip().casefold() for x in str(options.get('destination_filter') or '').split(',') if x.strip()]
    result, known = [], {}
    for stop_id, name, departures in sources:
        for row in departures:
            d = dict(row)
            d.setdefault('stop_id', stop_id)
            d.setdefault('stop_name', name)
            if routes and str(d.get('route','')).upper() not in routes:
                continue
            if destinations and not any(x in str(d.get('headsign','')).casefold() for x in destinations):
                continue
            if options.get('realtime_only') and not d.get('realtime'):
                continue
            if options.get('hide_terminus') and str(d.get('headsign','')).casefold() == str(d.get('stop_name','')).casefold():
                continue
            if d.get('trip_id'):
                key = (d['trip_id'], d['stop_id'], d.get('stop_sequence'), d.get('theoretical_time'))
                if key in known:
                    idx = known[key]
                    if d.get('realtime') and not result[idx].get('realtime'):
                        result[idx] = d
                    continue
                known[key] = len(result)
            result.append(d)
    result.sort(key=lambda d: (_timestamp(d.get('estimated_time') or d.get('theoretical_time')), str(d.get('stop_id','')), str(d.get('trip_id',''))))
    return result[:max(1, min(100, int(limit)))]
