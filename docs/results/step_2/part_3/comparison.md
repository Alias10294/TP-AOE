# Measured benchmark results

| Scenario | Replicas (start/end) | Orders | Input (s) | Input msg/s | Peak lag | Total (s) | Drain (s) | Effective msg/s | Drain msg/s | Active consumers (max) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| [autoscale-20261226T132823Z-4687bc](autoscale-20261226T132823Z-4687bc/summary.json) | 1/1 | 1800 | 13.38 | 134.52 | 1676 | 94.96 | 81.58 | 18.96 | 23.17 | 6 |
| [burst-r1-20261226T125354Z-bc90c3](burst-r1-20261226T125354Z-bc90c3/summary.json) | 1/1 | 1800 | 20.9 | 86.13 | 1702 | 310.17 | 289.27 | 5.8 | 5.92 | 1 |
| [burst-r3-20261226T130254Z-4fc4c8](burst-r3-20261226T130254Z-4fc4c8/summary.json) | 3/3 | 1800 | 17.68 | 101.79 | 1470 | 109.29 | 91.61 | 16.47 | 16.85 | 3 |
| [burst-r6-20261226T130631Z-f6a592](burst-r6-20261226T130631Z-f6a592/summary.json) | 6/6 | 1800 | 17.6 | 102.3 | 1144 | 60.44 | 42.85 | 29.78 | 29.63 | 6 |
| [burst-r8-20261226T131138Z-d00443](burst-r8-20261226T131138Z-d00443/summary.json) | 8/8 | 1800 | 16.5 | 109.1 | 1121 | 59.9 | 43.4 | 30.05 | 29.02 | 6 |
| [scale-down-20261226T131619Z-015b20](scale-down-20261226T131619Z-015b20/summary.json) | 8/1 | 1800 | 89.98 | 20.0 | 797 | 230.21 | 140.23 | 7.82 | 5.93 | 6 |
