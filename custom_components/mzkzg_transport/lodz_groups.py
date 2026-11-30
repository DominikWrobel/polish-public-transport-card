"""Build conservative local groups; never use MPK XML identifiers."""
import csv
import hashlib
import io
import math
import re
import unicodedata
import zipfile
from collections import defaultdict


def _key(name):
    name = ' '.join(unicodedata.normalize('NFKC', name).casefold().split())
    name = re.sub(r'\s+nż$', '', name)
    # Reverse street order denotes the same junction, but retain distance check.
    parts = [x.strip() for x in name.split('-')]
    return ' - '.join(sorted(parts)) if len(parts) == 2 else name


def _distance(a, b):
    try:
        lat1, lon1 = float(a['stop_lat']), float(a['stop_lon'])
        lat2, lon2 = float(b['stop_lat']), float(b['stop_lon'])
        if not all(map(math.isfinite, (lat1, lon1, lat2, lon2))):
            return math.inf
        x = math.radians(lon2-lon1)*math.cos(math.radians((lat1+lat2)/2))
        y = math.radians(lat2-lat1)
        return 6371000*math.hypot(x,y)
    except (ValueError, KeyError, TypeError):
        return math.inf


def build_groups(data):
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        with z.open('stops.txt') as f:
            rows = list(csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig')))
    by_id = {r['stop_id']: r for r in rows if r.get('stop_id')}
    parents, names = defaultdict(list), defaultdict(list)
    # Verified against the group response and current stops.txt, not inferred by radius.
    centrum_ids = {'521','524','539','542','543','744','2777','2811'}
    centrum = []
    for r in rows:
        sid, name = r.get('stop_id',''), r.get('stop_name','')
        if not sid or not name or (r.get('location_type') or '0') != '0':
            continue
        if not re.fullmatch(r'[a-zA-Z0-9_:+-]+', sid):
            continue
        if sid in centrum_ids:
            centrum.append(r)
            continue
        parent = r.get('parent_station')
        if parent and parent in by_id and by_id[parent].get('location_type') == '1':
            parents[parent].append(r)
        else:
            names[_key(name)].append(r)
    groups = []
    def add(name, members, key):
        if len(members) < 2:
            return
        gid = 'gtfs_' + hashlib.sha256(key.encode()).hexdigest()[:20]
        groups.append({'id': gid, 'name': name, 'stops': [
            {'id': 'gtfs:'+r['stop_id'], 'name': r['stop_name']} for r in sorted(members, key=lambda x:x['stop_id'])]})
    add("Piotrkowska Centrum", centrum, "verified:piotrkowska-centrum")
    for parent, members in parents.items():
        add(by_id[parent].get('stop_name') or members[0]['stop_name'], members, 'parent:'+parent)
    for name, members in names.items():
        clusters = []
        for r in sorted(members, key=lambda x:x['stop_id']):
            cluster = next((c for c in clusters if all(_distance(r, x) <= 250 for x in c)), None)
            if cluster is None:
                clusters.append([r])
            else:
                cluster.append(r)
        for c in clusters:
            add(c[0]['stop_name'], c, 'name:'+name+':'+c[0]['stop_id'])
    return sorted(groups, key=lambda g:(g['name'].casefold(), g['id']))
