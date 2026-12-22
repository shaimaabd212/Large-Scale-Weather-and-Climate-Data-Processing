# Station / year / element list (Milestone 2.1)

Source: `config/config.yaml`. Data: NOAA GHCN-Daily `by_year` files + `ghcnd-stations.txt`.

**Years:** 2020, 2021, 2022, 2023, 2024

**Elements kept:** TMAX, TMIN, TAVG (tenths °C → °C), PRCP (tenths mm → mm), SNOW, SNWD (mm)

**QC policy**
- Raw value `-9999` = missing → row dropped at ingest. **Missing is never treated as zero.**
- Non-empty Q-FLAG = failed NOAA quality check → rejected (`reject_reason = qflag`).
- Physical plausibility after unit conversion → rejected (`reject_reason = implausible`):
  TMAX −60…55 °C · TMIN −70…45 °C · PRCP 0…500 mm · SNOW/SNWD 0…2000 mm.
- Accounting must balance: bronze rows = accepted + rejected (`e2e_results_latest.json → accounting`).

| # | Station ID | Name (from config) | Found in inventory? (lat, lon, elevation) |
|---|---|---|---|
| 1 | USW00094847 | Detroit Metro AP | yes — 42.231, -83.331, 192 m |
| 2 | USW00014853 | Detroit Willow Run AP | yes — 42.237, -83.526, 216 m |
| 3 | USW00014839 | Milwaukee Mitchell AP | yes — 42.955, -87.904, 203 m |
| 4 | USW00014739 | Boston | yes — 42.361, -71.010, 3 m |
| 5 | USW00023174 | Los Angeles Intl AP | yes — 33.938, -118.387, 30 m |
| 6 | USW00012839 | Miami Intl AP | yes — 25.788, -80.317, 2 m |
| 7 | USW00024233 | Seattle Tacoma AP | yes — 47.445, -122.314, 112 m |
| 8 | USW00013904 | Austin Bergstrom Intl AP | yes — 30.183, -97.680, 147 m |
| 9 | USW00013722 | Raleigh AP | yes — 35.892, -78.782, 120 m |
| 10 | USW00024033 | Billings Intl AP | yes — 45.807, -108.546, 1094 m |
| 11 | USW00012960 | Houston Intercontinental AP | yes — 29.984, -95.361, 27 m |
| 12 | USW00013874 | Atlanta Hartsfield-Jackson Intl | yes — 33.630, -84.442, 308 m |
| 13 | USW00014922 | Minneapolis-St Paul Intl AP | yes — 44.885, -93.231, 254 m |
| 14 | USW00093037 | Colorado Springs Muni AP | yes — 38.809, -104.689, 1884 m |
| 15 | USW00021504 | Hilo Intl AP | yes — 19.719, -155.049, 9 m |
| 16 | USW00013881 | Charlotte Douglas AP | yes — 35.222, -80.954, 222 m |
| 17 | USW00023050 | Albuquerque Intl AP | yes — 35.042, -106.616, 1618 m |
| 18 | USW00024131 | Boise Air Terminal | yes — 43.567, -116.241, 860 m |
| 19 | USW00003928 | Wichita | yes — 37.654, -97.443, 427 m |
| 20 | USW00014735 | Albany Intl AP | yes — 42.747, -73.799, 85 m |
| 21 | USW00093805 | Tallahassee | yes — 30.398, -84.329, 54 m |
| 22 | USW00003145 | Yuma MCAS | yes — 32.650, -114.617, 65 m |
| 23 | USW00014926 | St Cloud Rgnl AP | yes — 45.544, -94.052, 310 m |
| 24 | USW00013897 | Nashville Intl AP | yes — 36.111, -86.688, 179 m |
| 25 | USW00003728 | McClellanville 7 NE | yes — 33.153, -79.364, 3 m |

## Extract volume (from `outputs/tables/data_manifest.json`, built 2026-12-21)

| Year | Raw file (bytes) | Lines scanned | Rows kept (25 stations, 6 elements, missing dropped) |
|---|---|---|---|
| 2020 | 173,924,662 | 37,168,315 | 40,238 |
| 2021 | 176,931,875 | 38,133,523 | 40,132 |
| 2022 | 177,274,980 | 38,181,514 | 40,118 |
| 2023 | 177,641,623 | 38,294,489 | 40,361 |
| 2024 | 178,086,840 | 38,456,072 | 41,648 |
| **Total** | **883,859,980** | **190,233,913** | **202,497** |

All 25 configured stations were found in `ghcnd-stations.txt`.
