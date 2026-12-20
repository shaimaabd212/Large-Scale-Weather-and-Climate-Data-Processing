"""GHCN-Daily unit conversion and QC helpers (pure Python; Spark-safe)."""

from __future__ import annotations

# GHCN-Daily: temperature elements stored as tenths of degrees Celsius;
# PRCP as tenths of millimetres; SNOW/SNWD as millimetres.

TEMP_ELEMENTS = frozenset({"TMAX", "TMIN", "TAVG"})
PRCP_ELEMENTS = frozenset({"PRCP"})
SNOW_ELEMENTS = frozenset({"SNOW", "SNWD"})


def convert_value(element: str, raw_value: int | float) -> float | None:
    """Convert a GHCN raw integer value to SI-ish teaching units.

    Returns:
        TMAX/TMIN/TAVG → °C
        PRCP → mm
        SNOW/SNWD → mm
        other → float(raw) unchanged
    """
    if raw_value is None:
        return None
    v = float(raw_value)
    if element in TEMP_ELEMENTS:
        return v / 10.0
    if element in PRCP_ELEMENTS:
        return v / 10.0
    if element in SNOW_ELEMENTS:
        return v
    return v


def qflag_is_ok(qflag: str | None, drop_nonzero: bool = True) -> bool:
    """GHCN Q-FLAG empty/blank means passed quality checks."""
    flag = (qflag or "").strip()
    if not drop_nonzero:
        return True
    return flag == ""


def plausible(
    element: str,
    value_si: float,
    *,
    tmax_c_min: float = -60.0,
    tmax_c_max: float = 55.0,
    tmin_c_min: float = -70.0,
    tmin_c_max: float = 45.0,
    prcp_mm_min: float = 0.0,
    prcp_mm_max: float = 500.0,
) -> bool:
    """Physical plausibility gate after unit conversion."""
    if element == "TMAX":
        return tmax_c_min <= value_si <= tmax_c_max
    if element == "TMIN":
        return tmin_c_min <= value_si <= tmin_c_max
    if element == "TAVG":
        return tmin_c_min <= value_si <= tmax_c_max
    if element == "PRCP":
        return prcp_mm_min <= value_si <= prcp_mm_max
    if element in SNOW_ELEMENTS:
        return 0.0 <= value_si <= 2000.0
    return True
