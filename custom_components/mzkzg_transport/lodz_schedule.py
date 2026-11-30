"""Łódź schedule index shared by all configured stops and three service days."""
from datetime import timedelta
from io import BytesIO
from collections import defaultdict
from array import array
import zipfile

from .gtfsrt_parser import _parse_gtfs_zip, _read_csv, _gtfs_seconds


def parse_schedule(data, today):
    """Include previous and next service days for trips crossing midnight."""
    combined = None
    for offset in (0, -1, 1):
        day = today + timedelta(days=offset)
        partial = _parse_gtfs_zip(data, day, strict_calendar=True)
        if combined is None:
            combined = partial
            for trip in combined['trips'].values():
                trip['_service_dates'] = [day]
            continue
        for tid, trip in partial['trips'].items():
            if tid in combined['trips']:
                combined['trips'][tid]['_service_dates'].append(day)
            else:
                trip['_service_dates'] = [day]
                combined['trips'][tid] = trip
    return combined


def parse_stop_times_many(gtfs, stop_ids):
    """Index all missing selected stops in two streaming scans, not one scan per stop.

    The second scan collects complete trip timing sequences for delay propagation,
    including feeds whose stop_times rows are not contiguous by trip.
    """
    wanted = set(stop_ids) - gtfs['stop_times'].keys()
    if not wanted:
        return
    raw = gtfs.get('_raw')
    if not raw:
        return
    trips = gtfs['trips']
    by_stop = {sid: [] for sid in wanted}
    by_trip = defaultdict(list)
    with zipfile.ZipFile(BytesIO(raw)) as z:
        header, rows = _read_csv(z, 'stop_times.txt')
        if not header:
            return
        ti, si, di, qi = [header.index(x) for x in ('trip_id','stop_id','departure_time','stop_sequence')]
        hi = header.index('stop_headsign') if 'stop_headsign' in header else -1
        pi = header.index('pickup_type') if 'pickup_type' in header else -1
        required = max(ti,si,di,qi)
        for parts in rows:
            if len(parts) <= required or parts[si] not in wanted or parts[ti] not in trips:
                continue
            if pi >= 0 and len(parts) > pi and parts[pi] == '1':
                continue
            seconds = _gtfs_seconds(parts[di])
            if seconds is None or not parts[qi].isdigit():
                continue
            tid,sid,seq = parts[ti],parts[si],int(parts[qi])
            h, remainder = divmod(seconds,3600)
            m, sec = divmod(remainder,60)
            trip = trips[tid]
            headsign = (parts[hi] if hi >= 0 and len(parts) > hi else '') or trip.get('headsign','')
            entry = {'trip_id':tid,'route_id':trip.get('route_id',''),'departure_time':(h,m,sec),'headsign':headsign,'stop_sequence':str(seq)}
            by_stop[sid].append(entry)
            by_trip[tid].append(entry)
        if by_trip:
            seq_times = defaultdict(list)
            last_stop = {}
            header, rows = _read_csv(z, 'stop_times.txt')
            for parts in rows:
                if len(parts) <= required or parts[ti] not in by_trip or not parts[qi].isdigit():
                    continue
                tid, seq = parts[ti],int(parts[qi])
                seconds = _gtfs_seconds(parts[di])
                if seconds is not None:
                    seq_times[tid].append((seq,seconds))
                if seq > last_stop.get(tid,(-1,''))[0]:
                    last_stop[tid] = (seq,parts[si])
            for tid, entries in by_trip.items():
                times = array('i', (value for pair in sorted(seq_times[tid]) for value in pair))
                for entry in entries:
                    entry['trip_times'] = times
                    if not entry['headsign'] and tid in last_stop:
                        entry['headsign'] = gtfs['stops'].get(last_stop[tid][1],{}).get('name','')
    gtfs['stop_times'].update(by_stop)
