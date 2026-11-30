"""MPK Łódź: official GTFS and GTFS-RT, with legacy XML fallback."""

import asyncio
import os
import io
import csv
import logging
import zipfile
from datetime import datetime, timedelta
from xml.etree import ElementTree

import aiohttp

from homeassistant.util import dt as dt_util

from .const import CONF_FALLBACK_MIN, DEFAULT_FALLBACK_MIN, DOMAIN, MAX_DEPARTURES, CONF_PROVIDER, CONF_STOPS, CONF_STOP_ID, CONF_NAME, PROVIDER_LODZ
from .http_utils import fetch_with_retry
from .lodz_vehicles import enrich_vehicle_equipment
from .group_identity import is_lodz_group
from .gtfsrt_alerts import alerts_for_stop, async_get_alerts

_LOGGER = logging.getLogger(__name__)
LODZ_URL = "https://rozklady.lodz.pl/Home/GetTimetableReal"
LODZ_TRIP_UPDATES = "https://otwarte.miasto.lodz.pl/wp-content/uploads/2025/06/trip_updates.bin"
LODZ_VEHICLE_POSITIONS = "https://otwarte.miasto.lodz.pl/wp-content/uploads/2025/06/vehicle_positions.bin"
LODZ_ALERTS = "https://otwarte.miasto.lodz.pl/wp-content/uploads/2025/06/alerts.bin"
LODZ_GTFS_URL = "https://otwarte.miasto.lodz.pl/wp-content/uploads/2025/06/GTFS.zip"
MAX_STOP_NR = 20
# Keep old groups working during migration; set False for GTFS-only mode.
LODZ_LEGACY_XML_FALLBACK = False
_GTFS_MAX_HOURS = 3


def _fallback_min(coord) -> int:
    return coord._options.get(CONF_FALLBACK_MIN, DEFAULT_FALLBACK_MIN) if hasattr(coord, "_options") else DEFAULT_FALLBACK_MIN


async def fetch(coord: "PolishTransportCoordinator") -> dict:
    """Use official GTFS and exact trip updates; retain XML for unresolved legacy IDs."""
    session = await coord._get_session()
    now = dt_util.now()
    shared = coord.hass.data[DOMAIN]
    lock = shared.setdefault("_lodz_static_lock", asyncio.Lock())
    async with lock:
        data = await _load_gtfs(coord, session)
        ids = _resolve_lodz_stops(data, str(coord.stop_id), coord.stop_name, legacy_group=_legacy_group(getattr(coord, "config_entry", None))) if data else []
        if ids and any(sid not in data["gtfs"]["stop_times"] for sid in ids):
            from .lodz_schedule import parse_stop_times_many
            # Batch all configured Łódź stops on the first scan of each service day.
            wanted = set(ids)
            for entry in coord.hass.config_entries.async_entries(DOMAIN):
                if entry.data.get(CONF_PROVIDER) != PROVIDER_LODZ:
                    continue
                stops = entry.data.get(CONF_STOPS) or [{"stop_id": entry.data.get(CONF_STOP_ID, ""), "name": entry.data.get(CONF_NAME, "")}]
                for stop in stops:
                    wanted.update(_resolve_lodz_stops(data, str(stop.get("stop_id", "")), stop.get("name", ""), legacy_group=_legacy_group(entry)))
            await coord.hass.async_add_executor_job(parse_stop_times_many, data["gtfs"], wanted)
    if not ids:
        if LODZ_LEGACY_XML_FALLBACK and not str(coord.stop_id).startswith("gtfs:"):
            _LOGGER.warning("Łódź: unresolved stop %s (%s); using XML only", coord.stop_id, coord.stop_name)
            return await _fetch_legacy_xml(coord, session, now)
        _LOGGER.warning("Łódź: unresolved GTFS stop %s (%s); no departures", coord.stop_id, coord.stop_name)
        return await _result(coord, session, now, [], [])
    gtfs = data["gtfs"]
    if not coord.stop_name or coord.stop_name == f"Przystanek {coord.stop_id}":
        coord.stop_name = gtfs["stops"][ids[0]]["name"]
    updates, positions = await _get_live_feeds(coord, session)
    departures = _build_departures(gtfs, ids, updates, positions, now, coord.provider)
    _LOGGER.debug("Łódź stop %s -> %s: %d departures, %d realtime; %d updated trips, %d positions",
                  coord.stop_id, ids, len(departures), sum(d["realtime"] for d in departures), len(updates), len(positions))
    return await _result(coord, session, now, departures, ids)


def _legacy_group(entry):
    unique = str(getattr(entry, "unique_id", "") or "")
    return unique.startswith("mpk_lodz_group_") and not unique.startswith(("mpk_lodz_group_gtfs_", "mpk_lodz_group_mpk_", "mpk_lodz_group_custom_"))


def _resolve_lodz_stops(data, configured_id, name, legacy_group=False):
    from .gtfsrt_parser import _normalize_stop_text
    stops = data["gtfs"]["stops"]
    mapping = data["stop_mapping"]
    if configured_id.startswith("gtfs:"):
        sid = configured_id[5:]
        return [sid] if sid in stops else []
    wanted = _normalize_stop_text(name)
    if wanted == _normalize_stop_text(f"Przystanek {configured_id}"):
        wanted = ""
    def matches(sid):
        return sid in stops and (not wanted or _normalize_stop_text(stops[sid]["name"]) == wanted)
    if legacy_group:
        # MPK group API returned internal GTFS stop_id, not stop_code.
        return [configured_id] if matches(configured_id) else []
    if ":" in configured_id:
        return []
    # Four-digit stop codes are the normal single-stop configuration.
    candidates = [sid for sid in mapping.get(configured_id, []) if matches(sid)]
    if candidates:
        return candidates
    # Older merged entries may have lost their original group unique_id.
    # Require exact name agreement before accepting an internal ID.
    if wanted and matches(configured_id):
        return [configured_id]
    if configured_id.isdigit():
        candidates = list(dict.fromkeys(sid for code, values in mapping.items()
            if code.isdigit() and int(code) == int(configured_id)
            for sid in values if matches(sid)))
        if len(candidates) == 1:
            return candidates
    return []


async def _fetch_legacy_xml(coord, session, now):
    parts = str(coord.stop_id).split(":", 1)
    numbers = [parts[1]] if len(parts) == 2 else [str(n) for n in range(1, MAX_STOP_NR + 1)]
    results = await asyncio.gather(*(_fetch_stop_board(session, parts[0], nr) for nr in numbers), return_exceptions=True)
    departures = []
    from .gtfsrt_parser import _normalize_stop_text
    for nr, result in zip(numbers, results):
        if not result or isinstance(result, Exception):
            continue
        body, name = result
        if coord.stop_name and coord.stop_name != f"Przystanek {coord.stop_id}" and _normalize_stop_text(name) != _normalize_stop_text(coord.stop_name):
            continue
        if (not coord.stop_name or coord.stop_name == f"Przystanek {coord.stop_id}") and name:
            coord.stop_name = name
        for d in _parse_board_xml(body, now, coord):
            d["stop_board"] = nr
            departures.append(d)
    await _enrich_lodz_vehicle_positions(session, departures)
    return await _result(coord, session, now, _deduplicate_prefer_rt(departures), [])


async def _result(coord, session, now, departures, ids):
    departures.sort(key=lambda d: d["estimated_time"])
    alerts, alerts_city = [], []
    try:
        alerts_city = await async_get_alerts(coord, session, LODZ_ALERTS)
        routes = {d.get("route") for d in departures}
        for sid in ids or [coord.stop_id]:
            for alert in alerts_for_stop(alerts_city, sid, routes):
                if alert not in alerts:
                    alerts.append(alert)
    except Exception as exc:
        _LOGGER.debug("Łódź alerts failed: %s", exc)
    return {"stop_id": coord.stop_id, "stop_name": coord.stop_name,
            "provider": coord.provider, "departures": departures if getattr(coord, "config_entry", None) and is_lodz_group(coord.config_entry) else departures[:MAX_DEPARTURES],
            "alerts": alerts, "alerts_city": alerts_city, "last_update": now.isoformat()}


async def _get_live_feeds(coord, session):
    import time
    shared = coord.hass.data[DOMAIN]
    lock = shared.setdefault("_lodz_rt_lock", asyncio.Lock())
    async with lock:
        cache = shared.get("_lodz_rt_cache")
        if cache and time.monotonic() - cache[0] < 15:
            return cache[1:]
        async def read(url):
            from google.transit import gtfs_realtime_pb2
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    resp.raise_for_status()
                    raw = await resp.read()
                feed = gtfs_realtime_pb2.FeedMessage()
                feed.ParseFromString(raw)
                if feed.header.timestamp and abs(time.time() - feed.header.timestamp) > 300:
                    _LOGGER.warning("Łódź stale realtime feed: %s", url)
                    return None
                return feed
            except Exception as exc:
                _LOGGER.warning("Łódź realtime download/parse failed: %s: %s", url, exc)
                return None
        tu, vp = await asyncio.gather(read(LODZ_TRIP_UPDATES), read(LODZ_VEHICLE_POSITIONS))
        updates = {(e.trip_update.trip.trip_id, e.trip_update.trip.start_date): e.trip_update for e in tu.entity
                   if e.HasField("trip_update") and e.trip_update.trip.trip_id} if tu else {}
        positions = {(e.vehicle.trip.trip_id, e.vehicle.trip.start_date): e.vehicle for e in vp.entity
                     if e.HasField("vehicle") and e.vehicle.trip.trip_id and e.vehicle.HasField("position")} if vp else {}
        shared["_lodz_rt_cache"] = (time.monotonic(), updates, positions)
        return updates, positions


def _undated_item(mapping, tid):
    return mapping.get((tid, ""), mapping.get(tid))


def _undated_service_date(dates, st, sid, now, update):
    """Assign undated RT updates to one service date, never to all three.

    Łódź often omits start_date. Prefer the schedule at the update's own stop
    and its absolute time/delay; fall back to the occurrence nearest now.
    """
    from .gtfsrt_parser import _scheduled_seconds
    reference = now.timestamp()
    h, m, sec = st["departure_time"]
    scheduled_seconds = h*3600+m*60+sec
    offset = 0
    if update is not None:
        if update.HasField("timestamp") and update.timestamp > 0:
            reference = update.timestamp
        if update.HasField("delay"):
            offset = update.delay
        candidates = []
        for stu in update.stop_time_update:
            seconds = _scheduled_seconds(stu, st, sid)
            if seconds is None:
                continue
            for field in ("departure", "arrival"):
                if not stu.HasField(field):
                    continue
                event = getattr(stu, field)
                if event.HasField("time") and event.time > 0:
                    candidates.append((0, event.time, seconds, 0))
                    break
                if event.HasField("delay"):
                    candidates.append((1, reference, seconds, event.delay))
                    break
        if candidates:
            _, reference, scheduled_seconds, offset = min(candidates, key=lambda x:x[0])
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return min(dates, key=lambda d: abs((midnight + timedelta(days=(d-now.date()).days, seconds=scheduled_seconds+offset)).timestamp()-reference))


def _feed_item(mapping, tid, service_date, undated_date):
    key = (tid, service_date.strftime("%Y%m%d"))
    if key in mapping:
        return mapping[key]
    return _undated_item(mapping, tid) if service_date == undated_date else None


def _build_departures(gtfs, ids, updates, positions, now, provider):
    from .gtfsrt_parser import _scheduled_seconds
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    result = []
    for sid in ids:
        for st in gtfs["stop_times"].get(sid, []):
            tid, rid = st["trip_id"], st["route_id"]
            trip = gtfs["trips"].get(tid, {})
            route = gtfs["routes"].get(rid, {})
            dates = trip.get("_service_dates", [now.date()])
            undated = _undated_item(updates, tid)
            undated_date = _undated_service_date(dates, st, sid, now, undated)
            for service_date in dates:
                day = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=(service_date-now.date()).days)
                h, m, sec = st["departure_time"]
                scheduled = day + timedelta(hours=h, minutes=m, seconds=sec)
                seq = int(st.get("stop_sequence") or 0)
                tu = _feed_item(updates, tid, service_date, undated_date)
                delay, vehicle, skipped = None, None, False
                if tu is not None and (not tu.trip.start_date or tu.trip.start_date == day.strftime("%Y%m%d")):
                    if tu.trip.schedule_relationship in (3, 7):
                        continue
                    if tu.HasField("delay"):
                        delay = tu.delay
                    if tu.HasField("vehicle"):
                        vehicle = tu.vehicle.label or tu.vehicle.id or None
                    prior = []
                    exact = []
                    for u in tu.stop_time_update:
                        if (u.HasField("stop_sequence") and u.stop_sequence == seq and (not u.stop_id or u.stop_id == sid)) or (not u.HasField("stop_sequence") and u.stop_id == sid):
                            exact.append(u)
                        elif u.HasField("stop_sequence") and u.stop_sequence < seq:
                            prior.append(u)
                    for u in sorted(prior, key=lambda x: x.stop_sequence) + exact:
                        if u.schedule_relationship == 2:  # NO_DATA resets propagated delay
                            delay = None
                            continue
                        if u.schedule_relationship == 1:  # SKIPPED
                            if u in exact:
                                skipped = True
                            continue
                        for field in ("departure", "arrival"):
                            if not u.HasField(field):
                                continue
                            event = getattr(u, field)
                            if event.HasField("time") and event.time > 0:
                                seconds = h*3600+m*60+sec if u in exact else _scheduled_seconds(u, st, sid)
                                if seconds is not None:
                                    delay = int(event.time - (day + timedelta(seconds=seconds)).timestamp())
                                    break
                            if event.HasField("delay"):
                                delay = event.delay
                                break
                if skipped:
                    continue
                estimated = scheduled + timedelta(seconds=delay or 0)
                if estimated < now - timedelta(minutes=1) or estimated > now + timedelta(hours=_GTFS_MAX_HOURS):
                    continue
                d = {"route": route.get("short_name", rid), "headsign": st.get("headsign") or trip.get("headsign", ""),
                     "estimated_time": estimated.isoformat(), "theoretical_time": scheduled.isoformat(),
                     "delay_seconds": delay or 0, "realtime": delay is not None, "trip_id": tid, "stop_id": sid, "stop_sequence": seq, "service_date": service_date.isoformat(),
                     "stop_name": gtfs["stops"][sid]["name"], "stop_code": gtfs["stops"][sid].get("stop_code"),
                     "vehicle_type": route.get("type", "bus"), "route_color": route.get("color"),
                     "wheelchair_accessible": trip.get("wheelchair"), "bike_allowed": trip.get("bike"),
                     "vehicle_code": vehicle.split("/")[-1] if vehicle else None, "provider": provider}
                vp = _feed_item(positions, tid, service_date, undated_date)
                if vp is not None and (not vp.trip.start_date or vp.trip.start_date == day.strftime("%Y%m%d")):
                    pos = vp.position
                    if pos.latitude or pos.longitude:
                        d.update(vehicle_lat=pos.latitude, vehicle_lng=pos.longitude)
                        if pos.HasField("bearing"):
                            d["vehicle_direction"] = pos.bearing
                        if pos.HasField("speed"):
                            d["vehicle_speed"] = round(pos.speed*3.6)
                        if not d["vehicle_code"]:
                            code = vp.vehicle.label or vp.vehicle.id
                            d["vehicle_code"] = code.split("/")[-1] if code else None
                enrich_vehicle_equipment(d)
                result.append(d)
    return result


def _deduplicate_prefer_rt(departures: list) -> list:
    seen: dict[tuple, dict] = {}
    seen_rt: dict[tuple, dict] = {}
    for d in departures:
        t = (d.get("theoretical_time") or d.get("estimated_time") or "")[:16]
        h = (d.get("headsign") or "").strip()
        key = (d.get("route"), t, h)
        key_rt = (d.get("route"), t)

        existing = seen.get(key)
        if existing:
            if d.get("realtime") and not existing.get("realtime"):
                seen[key] = d
            continue

        if not h and key_rt in seen_rt:
            existing_no_hs = seen_rt[key_rt]
            if d.get("realtime") and not existing_no_hs.get("realtime"):
                seen_rt[key_rt] = d
                seen[key] = d
            continue

        seen[key] = d
        seen_rt[key_rt] = d

    return list(seen.values())


async def _fetch_stop_board(session, stop_id: str, stop_nr: str):
    """Fetch XML for a single stop board."""
    url = f"{LODZ_URL}?busStopId={stop_id}&busStopNr={stop_nr}"
    text = await fetch_with_retry(session, url, as_text=True)
    if not text or not text.strip():
        return None
    try:
        root = ElementTree.fromstring(text)
    except ElementTree.ParseError:
        return None
    stop_el = root.find("Stop")
    stop_name = stop_el.get("name") if stop_el is not None else None
    return text, stop_name


def _parse_board_xml(text: str, now, coord) -> list:
    """Parse departures from a single stop board XML."""
    root = ElementTree.fromstring(text)
    departures = []
    for day in root.iter("Day"):
        for route_el in day.iter("R"):
            route = route_el.get("nr", "?")
            headsign = route_el.get("dir", "—")
            vuw = route_el.get("vuw", "")

            for s in route_el.iter("S"):
                tm = s.get("tm", "")
                is_realtime = s.get("veh") == "T"
                nb = s.get("nb", "")

                estimated_dt = None
                if "min" in tm:
                    try:
                        minutes = int(tm.replace("min", "").strip())
                    except ValueError:
                        minutes = 0
                    estimated_dt = now + timedelta(minutes=minutes)
                else:
                    try:
                        th = s.get("th", "0") or "0"
                        h, m = int(th), int(tm)
                        estimated_dt = now.replace(hour=h, minute=m, second=0, microsecond=0)
                        if (estimated_dt - now).total_seconds() < -60:
                            continue
                    except (ValueError, TypeError):
                        continue

                if estimated_dt is None:
                    continue

                departures.append({
                    "route": route,
                    "headsign": headsign,
                    "estimated_time": estimated_dt.isoformat(),
                    "theoretical_time": estimated_dt.isoformat(),
                    "delay_seconds": 0,
                    "realtime": is_realtime,
                    "vehicle_type": "tram" if route_el.get("vt") == "T" else "bus",
                    "bike_allowed": "R" in vuw,
                    "wheelchair_accessible": "N" in vuw,
                    "air_conditioning": "K" in vuw,
                    "ticket_machine": "B" in vuw,
                    "vehicle_code": nb if nb and nb != "0" else None,
                    "provider": coord.provider,
                })
    return departures


async def _load_gtfs(coord, session=None) -> dict | None:
    """Load Łódź GTFS data with persistent file-based caching + HTTP HEAD freshness check.

    Returns {"stop_mapping": {...}, "gtfs": {...}} or None on failure.
    Cached in memory per day; persisted to disk zip across restarts.
    """
    cache = coord.hass.data[DOMAIN].setdefault("_lodz_gtfs_data", {})
    today = dt_util.now().strftime("%Y%m%d")
    if cache.get("_date") == today and "stop_mapping" in cache and "gtfs" in cache:
        return cache

    zip_bytes = await _get_gtfs_zip(coord, session)
    if zip_bytes is None:
        if cache.get("gtfs"):
            _LOGGER.debug("Łódź GTFS download failed, using stale cache")
            return cache
        return None

    try:
        z = zipfile.ZipFile(io.BytesIO(zip_bytes))

        # Build stop mapping from stops.txt
        mapping: dict[str, list[str]] = {}
        with z.open("stops.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                stop_code = row.get("stop_code", "").strip()
                stop_id = row.get("stop_id", "").strip()
                if stop_code and stop_id:
                    ids = mapping.setdefault(stop_code, [])
                    if stop_id not in ids:
                        ids.append(stop_id)

        # Parse full GTFS schedule
        from .lodz_schedule import parse_schedule
        gtfs = await coord.hass.async_add_executor_job(parse_schedule, zip_bytes, dt_util.now().date())

        for code, ids in mapping.items():
            for sid in ids:
                if sid in gtfs["stops"]:
                    gtfs["stops"][sid]["stop_code"] = code
        result = {"stop_mapping": mapping, "gtfs": gtfs, "_date": today}
        cache.clear()
        cache.update(result)
        _LOGGER.debug("Łódź GTFS data loaded: %d stops mapped", len(mapping))
        return result
    except Exception as exc:
        _LOGGER.debug("Łódź GTFS data parse failed: %s", exc)
        return cache if cache.get("gtfs") else None


async def _get_gtfs_zip(coord, session=None) -> bytes | None:
    """Share the persistent archive between config flows and all coordinators."""
    shared = coord.hass.data.setdefault(DOMAIN, {})
    async with shared.setdefault("_lodz_zip_lock", asyncio.Lock()):
        return await _get_gtfs_zip_unlocked(coord, session)


async def _get_gtfs_zip_unlocked(coord, session=None) -> bytes | None:
    """Get GTFS zip bytes from disk cache or download, with HTTP HEAD freshness check."""
    from homeassistant.helpers.aiohttp_client import async_get_clientsession

    config_dir = coord.hass.config.path()
    cache_dir = os.path.join(config_dir, DOMAIN)
    loop = coord.hass.loop

    def _ensure_dir():
        os.makedirs(cache_dir, exist_ok=True)
    await loop.run_in_executor(None, _ensure_dir)
    
    zip_path = os.path.join(cache_dir, "lodz_gtfs.zip")
    meta_path = os.path.join(cache_dir, "lodz_gtfs_meta.txt")

    # Check if disk cache is fresh (skip download if same-day HEAD already passed)
    today = dt_util.now().strftime("%Y%m%d")
    disk_date = ""

    def _read_meta():
        try:
            return open(meta_path).read().strip()
        except (OSError, IOError):
            return ""
    
    def _meta_exists():
        return os.path.exists(meta_path)
    
    if await loop.run_in_executor(None, _meta_exists):
        disk_date = await loop.run_in_executor(None, _read_meta)

    http_session = session or async_get_clientsession(coord.hass)

    def _zip_exists():
        return os.path.exists(zip_path)

    def _read_zip():
        try:
            with open(zip_path, "rb") as f:
                return f.read()
        except (OSError, IOError):
            return None

    if disk_date.split("|", 1)[0] == today and await loop.run_in_executor(None, _zip_exists):
        data = await loop.run_in_executor(None, _read_zip)
        if data:
            _LOGGER.debug("Łódź GTFS loaded from disk cache (%d bytes)", len(data))
            return data

    # Check freshness with HEAD request
    need_download = True
    if await loop.run_in_executor(None, _zip_exists):
        try:
            async with http_session.head(
                LODZ_GTFS_URL, timeout=aiohttp.ClientTimeout(total=15)
            ) as resp:
                if resp.status == 200:
                    remote_etag = resp.headers.get("ETag", "")
                    remote_last_modified = resp.headers.get("Last-Modified", "")
                    local_meta = ""

                    def _read_meta_val():
                        try:
                            with open(meta_path) as f:
                                content = f.read().strip()
                                return content.split("|")[-1] if "|" in content else ""
                        except Exception:
                            return ""
                    
                    if await loop.run_in_executor(None, _meta_exists):
                        local_meta = await loop.run_in_executor(None, _read_meta_val)
                    
                    if (remote_etag and local_meta == remote_etag) or \
                       (not remote_etag and remote_last_modified and local_meta == remote_last_modified):
                        need_download = False
        except Exception:
            pass

    if need_download:
        try:
            async with http_session.get(
                LODZ_GTFS_URL, timeout=aiohttp.ClientTimeout(total=120)
            ) as resp:
                if resp.status != 200:
                    _LOGGER.debug("Łódź GTFS download failed: HTTP %d", resp.status)
                    return await loop.run_in_executor(None, _read_zip)
                data = await resp.read()
        except Exception as exc:
            _LOGGER.debug("Łódź GTFS download error: %s", exc)
            return await loop.run_in_executor(None, _read_zip)

        def _write_cache():
            try:
                with zipfile.ZipFile(io.BytesIO(data)) as archive:
                    if not {"stops.txt", "trips.txt", "stop_times.txt", "routes.txt"}.issubset(archive.namelist()):
                        return False
                temp = zip_path + ".tmp"
                with open(temp, "wb") as f:
                    f.write(data)
                os.replace(temp, zip_path)
                return True
            except Exception:
                return False

        if not await loop.run_in_executor(None, _write_cache):
            return await loop.run_in_executor(None, _read_zip)
        
        remote_etag = resp.headers.get("ETag", "")
        remote_last_modified = resp.headers.get("Last-Modified", "")
        meta_value = f"{today}|{remote_etag or remote_last_modified}"
        
        def _write_meta():
            try:
                with open(meta_path, "w") as f:
                    f.write(meta_value)
            except Exception:
                pass
        
        await loop.run_in_executor(None, _write_meta)

        _LOGGER.debug("Łódź GTFS downloaded: %d bytes", len(data))
        return data

    # Disk cache is fresh enough
    def _mark_checked():
        try:
            with open(meta_path, "w") as f:
                f.write(f"{today}|{remote_etag or remote_last_modified}")
        except OSError:
            pass
    await loop.run_in_executor(None, _mark_checked)
    data = await loop.run_in_executor(None, _read_zip)
    if data:
        _LOGGER.debug("Łódź GTFS loaded from disk cache (fresh, %d bytes)", len(data))
        return data
    return None


async def _enrich_lodz_vehicle_positions(session, departures: list) -> None:
    """Fetch GTFS-RT vehicle positions and add vehicle_lat/lng to departures."""
    if not any(d.get("vehicle_code") for d in departures):
        return

    positions = {}
    try:
        from google.transit import gtfs_realtime_pb2

        async with session.get(LODZ_VEHICLE_POSITIONS, timeout=10) as resp:
            if resp.status != 200:
                return
            raw = await resp.read()

        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(raw)
        for entity in feed.entity:
            if not entity.HasField("vehicle"):
                continue
            v = entity.vehicle
            vid = v.vehicle.id or v.vehicle.label or ""
            vid = vid.split("/")[-1] if "/" in vid else vid
            if not vid or not v.HasField("position"):
                continue
            positions[vid] = {
                "lat": v.position.latitude,
                "lng": v.position.longitude,
            }
            try:
                positions[vid]["bearing"] = v.position.bearing if v.position.HasField("bearing") else None
            except (ValueError, AttributeError):
                pass
            try:
                positions[vid]["speed"] = v.position.speed if v.position.HasField("speed") else None
            except (ValueError, AttributeError):
                pass

        for d in departures:
            vc = d.get("vehicle_code", "")
            if vc and vc in positions:
                p = positions[vc]
                d["vehicle_lat"] = p["lat"]
                d["vehicle_lng"] = p["lng"]
                if p.get("bearing") is not None:
                    d["vehicle_direction"] = p["bearing"]
                if p.get("speed") is not None:
                    d["vehicle_speed"] = round(p["speed"] * 3.6)
    except Exception as e:
        _LOGGER.debug("Łódź vehicle positions failed: %s", e)

