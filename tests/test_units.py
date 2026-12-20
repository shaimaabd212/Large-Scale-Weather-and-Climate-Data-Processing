"""Unit tests for GHCN unit conversion and QC helpers."""

from bd05.units import convert_value, plausible, qflag_is_ok


def test_temp_tenths_to_celsius():
    assert convert_value("TMAX", 250) == 25.0
    assert convert_value("TMIN", -65) == -6.5
    assert convert_value("TAVG", 0) == 0.0


def test_prcp_tenths_to_mm():
    assert convert_value("PRCP", 100) == 10.0
    assert convert_value("PRCP", 0) == 0.0


def test_snow_already_mm():
    assert convert_value("SNOW", 25) == 25.0
    assert convert_value("SNWD", 100) == 100.0


def test_qflag_empty_ok():
    assert qflag_is_ok("") is True
    assert qflag_is_ok(None) is True
    assert qflag_is_ok(" ") is True


def test_qflag_nonzero_rejected():
    assert qflag_is_ok("G") is False
    assert qflag_is_ok("I") is False
    assert qflag_is_ok("G", drop_nonzero=False) is True


def test_plausible_bounds():
    assert plausible("TMAX", 30.0) is True
    assert plausible("TMAX", 99.0) is False
    assert plausible("TMIN", -80.0) is False
    assert plausible("PRCP", -1.0) is False
    assert plausible("PRCP", 12.5) is True
