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

| # | Station ID | Name (from config) | Found in inventory? |
|---|---|---|---|
| 1 | USW00094847 | Detroit Metro AP | |
| 2 | USW00014853 | Detroit Willow Run AP | |
| 3 | USW00014839 | Milwaukee Mitchell AP | |
| 4 | USW00014739 | Boston | |
| 5 | USW00023174 | Los Angeles Intl AP | |
| 6 | USW00012839 | Miami Intl AP | |
| 7 | USW00024233 | Seattle Tacoma AP | |
| 8 | USW00013904 | Austin Bergstrom Intl AP | |
| 9 | USW00013722 | Raleigh AP | |
| 10 | USW00024033 | Billings Intl AP | |
| 11 | USW00012960 | Houston Intercontinental AP | |
| 12 | USW00013874 | Atlanta Hartsfield-Jackson Intl | |
| 13 | USW00014922 | Minneapolis-St Paul Intl AP | |
| 14 | USW00093037 | Colorado Springs Muni AP | |
| 15 | USW00021504 | Hilo Intl AP | |
| 16 | USW00013881 | Charlotte Douglas AP | |
| 17 | USW00023050 | Albuquerque Intl AP | |
| 18 | USW00024131 | Boise Air Terminal | |
| 19 | USW00003928 | Wichita | |
| 20 | USW00014735 | Albany Intl AP | |
| 21 | USW00093805 | Tallahassee | |
| 22 | USW00003145 | Yuma MCAS | |
| 23 | USW00014926 | St Cloud Rgnl AP | |
| 24 | USW00013897 | Nashville Intl AP | |
| 25 | USW00003728 | McClellanville 7 NE | |

Fill "Found in inventory?" from `outputs/tables/data_manifest.json → stations_found`
(the pipeline logs a warning for any ID that is missing).
