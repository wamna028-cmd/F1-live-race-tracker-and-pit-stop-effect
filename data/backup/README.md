# Backup data

`abu_dhabi_gp_2026_reconstructed.csv` - 2026 Abu Dhabi GP (Yas Marina, 6 Dec 2026, round 23, 58 laps), session_key 99023.

* REAL: official results (winner VER 1:27:36.635, PIA +1.672, ANT +2.315, RUS +9.533, NOR +13.790 incl. 5 s penalty, order 1-10),
  Lindblad out on lap 1, Verstappen's second stop on lap 34 onto softs, Verstappen passes Piastri on lap 57.
* ASSUMED: order/gaps of cars 6-20, Bottas' retirement lap, other stop laps/tyres, driver numbers.
* SIMULATED: every individual lap time (generated so cumulative times reproduce the official gaps).

True lap-by-lap data: `python scripts/export_csv.py` (downloads from OpenF1).
View this race in the dashboard: http://localhost:8080/?session_key=99023
