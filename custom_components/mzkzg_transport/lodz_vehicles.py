"""Local vehicle equipment rules supplied by the user for Łódź."""


def _expand(ranges, singles=()):
    return frozenset(singles) | frozenset(n for a, b in ranges for n in range(a, b + 1))


TRAM_AC = _expand(
    [(1201, 1215), (1578, 1599), (1881, 1892), (2370, 2399), (2851, 2860)],
    [1751, 1861, 1952, 1960, 1058],
)
TRAM_LOW_FLOOR = TRAM_AC | _expand(
    [(2794, 2799), (2366, 2369), (2491, 2498), (2542, 2548),
     (1862, 1874), (1951, 1960), (1051, 1060)],
    [2697, 2698, 2699, 2899, 2997, 2998, 2999, 2364, 2365],
)


def enrich_vehicle_equipment(departure):
    """Set card-compatible flags; unknown or unassigned trams remain unknown."""
    kind = departure.get("vehicle_type")
    if kind == "bus":
        low, ac = True, True
    elif kind == "tram":
        code = str(departure.get("vehicle_code") or "").strip()
        # Łódź GTFS-RT encodes tram fleet numbers with an offset of 3000.
        # Keep vehicle_code unchanged for matching the vehicle on the map.
        raw_number = int(code) if len(code) == 4 and code.isascii() and code.isdecimal() else None
        number = raw_number - 3000 if raw_number is not None and 4000 <= raw_number <= 9999 else None
        if number is not None:
            departure["vehicle_number"] = str(number)
        if number in TRAM_LOW_FLOOR:
            low, ac = True, number in TRAM_AC
        else:
            low, ac = None, None
    else:
        return
    departure.update(wheelchair_accessible=low, low_floor=low, air_conditioning=ac)
