"""Ingest parsing tests (no network)."""

from bd05.ingest import _parse_ghcn_line, year_filename


def test_year_filename():
    assert year_filename(2024) == "2024.csv.gz"


def test_parse_ghcn_line_ok():
    line = "USW00094847,20240101,TMAX,40,,,C,\n"
    parsed = _parse_ghcn_line(line)
    assert parsed is not None
    sid, ymd, element, value, mflag, qflag, sflag, obstime = parsed
    assert sid == "USW00094847"
    assert ymd == "20240101"
    assert element == "TMAX"
    assert value == 40
    assert qflag == ""


def test_parse_ghcn_line_with_qflag():
    line = "USW00094847,20240102,TMIN,-9999,,G,C,"
    parsed = _parse_ghcn_line(line)
    assert parsed is not None
    assert parsed[3] == -9999
    assert parsed[5] == "G"


def test_parse_ghcn_line_bad():
    assert _parse_ghcn_line("not,enough") is None
