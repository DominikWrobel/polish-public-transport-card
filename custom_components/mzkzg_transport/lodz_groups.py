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


GROUP_URL = 'https://rozklady.lodz.pl/Home/GetMapBusStopGroupList'


def parse_official_groups(raw, gtfs_data):
    """MPK member IDs are GTFS stop_id, never public stop_code."""
    if not isinstance(raw, list):
        raise ValueError('Expected list of MPK groups')
    with zipfile.ZipFile(io.BytesIO(gtfs_data)) as z:
        with z.open('stops.txt') as f:
            rows = {r['stop_id']: r for r in csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig'))}
    groups = []
    seen = set()
    for item in raw:
        if not isinstance(item, list) or len(item) < 5 or not isinstance(item[4], list):
            raise ValueError('Invalid MPK group structure')
        gid = str(item[0])
        if not gid.isdecimal() or gid in seen:
            raise ValueError('Invalid/duplicate MPK group ID')
        seen.add(gid)
        members = {}
        for member in item[4]:
            if not isinstance(member, list) or len(member) < 2:
                raise ValueError('Invalid MPK stop structure')
            sid = str(member[0])
            if sid in rows and (rows[sid].get('location_type') or '0') == '0':
                members[sid] = {'id': 'gtfs:'+sid, 'name': rows[sid]['stop_name']}
        if members:
            groups.append({'id': 'mpk_'+gid, 'name': str(item[1]), 'stops': list(members.values())})
    if not groups:
        raise ValueError('No MPK groups matched GTFS')
    return sorted(groups, key=lambda g: (g['name'].casefold(), g['id']))


async def load_groups(flow, data, *, official_only=False):
    """Refresh official group definitions on demand at most once per 24h; persist last good response."""
    import asyncio
    import json
    import logging
    import time
    from pathlib import Path
    import aiohttp
    from homeassistant.helpers.aiohttp_client import async_get_clientsession
    from .const import DOMAIN
    logger = logging.getLogger(__name__)
    shared = flow.hass.data.setdefault(DOMAIN, {})
    path = Path(flow.hass.config.path(DOMAIN, 'lodz_groups.json'))
    def read():
        try:
            return json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return {}
    def write(payload):
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
        tmp.replace(path)
    async with shared.setdefault('_lodz_groups_lock', asyncio.Lock()):
        cached = await flow.hass.async_add_executor_job(read)
        if not isinstance(cached, dict):
            cached = {}
        if time.time() - cached.get('timestamp', 0) < 86400:
            try:
                return await flow.hass.async_add_executor_job(parse_official_groups, cached['groups'], data)
            except (ValueError, KeyError, TypeError):
                pass
        try:
            last_attempt = shared.get('_lodz_group_attempt', -float('inf'))
            if time.monotonic() - last_attempt < 300:
                raise RuntimeError('MPK retry deferred')
            shared['_lodz_group_attempt'] = time.monotonic()
            session = async_get_clientsession(flow.hass)
            async with session.get(GROUP_URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                resp.raise_for_status()
                raw = await resp.json(content_type=None)
            groups = await flow.hass.async_add_executor_job(parse_official_groups, raw, data)
            try:
                await flow.hass.async_add_executor_job(write, {'timestamp': time.time(), 'groups': raw})
            except OSError as exc:
                logger.warning('Łódź group cache write failed: %s', exc)
            return groups
        except Exception as exc:
            logger.warning('Łódź official groups unavailable: %s', exc)
        try:
            return await flow.hass.async_add_executor_job(parse_official_groups, cached['groups'], data)
        except (ValueError, KeyError, TypeError):
            if official_only:
                return []
            groups = await flow.hass.async_add_executor_job(build_groups, data)
            for group in groups:
                group["name"] += " (GTFS)"
            return groups


def stop_catalog(data, *, internal=False):
    """Public codes for individual entries; explicit internal IDs for group members."""
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        with z.open('stops.txt') as f:
            rows = list(csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig')))
    results = {}
    for r in rows:
        if (r.get('location_type') or '0') != '0' or not r.get('stop_name'):
            continue
        sid, code = r.get('stop_id','').strip(), r.get('stop_code','').strip()
        if not sid or not re.fullmatch(r'[a-zA-Z0-9_:+-]+', sid):
            continue
        ident = 'gtfs:'+sid if internal else code
        if not ident:
            continue
        results.setdefault(ident, {'id': ident, 'name': r['stop_name'], 'code': code})
    return sorted(results.values(), key=lambda x:(x['name'].casefold(), x['code'], x['id']))
