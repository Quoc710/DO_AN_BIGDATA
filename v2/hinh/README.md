# Figures of the paper (V2)

* `charts_bang3.py` draws Figures 2 to 4 (throughput, shortfall and median latency of Table 3) in English and Vietnamese into `fig/en` and `fig/vi`. The numbers are the means and 95% intervals of Table 3, typed in from `ket-qua-cong-cu/20261118-1300-day-du/ket-qua-A.csv` and `ket-qua-B.csv`.
* `charts_bang6.py` draws Figure 5 (query times of Table 6) into `fig2/en` and `fig2/vi`.

Run with `python charts_bang3.py` and `python charts_bang6.py` (needs matplotlib). Figure 1 (architecture) is a separate drawing and is not produced by these scripts.
