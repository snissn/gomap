### 128 B payload; 50,000 rows; 6 fresh repetitions

| Query / metric | Heap | Prior FDW | New FDW | Paired candidate/prior |
|---|---:|---:|---:|---:|
| mixed / ops/s | 15083.91 | 11989.23 | 13251.94 | 114.0% (101.9–125.1%) |
| mixed / point p50_us | 28.28 | 36.50 | 29.11 | 81.7% (76.9–88.3%) |
| mixed / point p99_us | 136.97 | 199.33 | 163.49 | 85.2% (65.8–95.8%) |
| mixed / update p50_us | 318.07 | 391.00 | 398.82 | 100.7% (91.4–119.7%) |
| mixed / update p99_us | 1030.79 | 1568.35 | 1827.54 | 122.5% (71.2–192.4%) |
| point / ops/s | 20907.24 | 15918.50 | 20883.71 | 137.2% (85.7–178.2%) |
| point / point p50_us | 28.05 | 42.72 | 27.64 | 65.8% (45.8–128.9%) |
| point / point p99_us | 105.53 | 138.33 | 146.40 | 102.2% (56.9–145.8%) |
| update / ops/s | 3236.40 | 2564.31 | 2653.33 | 104.0% (76.4–137.1%) |
| update / update p50_us | 237.95 | 331.41 | 327.56 | 101.7% (82.2–115.3%) |
| update / update p99_us | 959.01 | 1314.07 | 1130.32 | 78.6% (54.3–287.4%) |
| batch-update / ops/s | 2566.11 | 1772.19 | 1670.03 | 91.3% (88.2–110.6%) |
| batch-update / batch-update p50_us | 353.83 | 480.15 | 459.58 | 99.0% (91.1–108.7%) |
| batch-update / batch-update p99_us | 765.44 | 2023.28 | 2415.94 | 121.0% (81.3–170.7%) |

Medians over matched repetitions, not a pooled percentile. Wall throughput includes oracle computation.

### 1,024 B payload; 8,192 rows; 2 fresh repetitions

| Query / metric | Heap | Prior FDW | New FDW | Paired candidate/prior |
|---|---:|---:|---:|---:|
| mixed / ops/s | 14540.51 | 10805.22 | 12213.60 | 113.0% (111.2–114.8%) |
| mixed / point p50_us | 28.39 | 43.78 | 41.73 | 95.6% (87.1–104.0%) |
| mixed / point p99_us | 142.24 | 192.09 | 166.93 | 86.9% (86.0–87.9%) |
| mixed / update p50_us | 315.98 | 422.80 | 394.81 | 93.4% (90.6–96.3%) |
| mixed / update p99_us | 1543.25 | 2175.13 | 2016.13 | 94.1% (88.3–99.9%) |
| point / ops/s | 17913.53 | 16367.65 | 18287.43 | 114.8% (79.2–150.5%) |
| point / point p50_us | 40.04 | 41.07 | 39.21 | 99.8% (63.5–136.2%) |
| point / point p99_us | 90.69 | 164.33 | 105.21 | 64.6% (57.6–71.6%) |
| range / ops/s | 3392.40 | 2951.34 | 3164.62 | 107.2% (104.1–110.4%) |
| range / range p50_us | 93.28 | 160.65 | 168.84 | 105.1% (102.8–107.3%) |
| range / range p99_us | 557.69 | 564.84 | 314.85 | 55.8% (49.9–61.7%) |
| bucket / ops/s | 2304.63 | 1487.12 | 1617.60 | 108.8% (108.3–109.3%) |
| bucket / bucket p50_us | 155.64 | 318.23 | 265.59 | 83.4% (82.5–84.4%) |
| bucket / bucket p99_us | 320.58 | 1324.57 | 1048.25 | 82.9% (71.6–94.2%) |
| update / ops/s | 2758.47 | 2676.70 | 2707.07 | 101.1% (100.8–101.5%) |
| update / update p50_us | 240.00 | 328.15 | 332.75 | 101.4% (99.2–103.6%) |
| update / update p99_us | 1843.57 | 1376.40 | 1102.11 | 76.2% (65.6–86.7%) |
| batch-update / ops/s | 2276.45 | 1412.37 | 1282.09 | 91.3% (84.4–98.2%) |
| batch-update / batch-update p50_us | 407.06 | 614.64 | 602.17 | 98.1% (94.8–101.4%) |
| batch-update / batch-update p99_us | 901.13 | 2180.44 | 3006.71 | 140.4% (126.9–154.0%) |

Medians over matched repetitions, not a pooled percentile. Wall throughput includes oracle computation.

### 4,096 B payload; 8,192 rows; 2 fresh repetitions

| Query / metric | Heap | Prior FDW | New FDW | Paired candidate/prior |
|---|---:|---:|---:|---:|
| mixed / ops/s | 10821.80 | 7788.12 | 10413.44 | 135.0% (119.0–151.0%) |
| mixed / point p50_us | 35.14 | 62.78 | 37.91 | 61.3% (54.7–67.9%) |
| mixed / point p99_us | 205.39 | 282.02 | 168.65 | 60.0% (54.8–65.3%) |
| mixed / update p50_us | 420.01 | 479.55 | 423.74 | 88.4% (84.4–92.4%) |
| mixed / update p99_us | 5395.14 | 2447.11 | 1899.03 | 79.1% (68.4–89.8%) |
| point / ops/s | 13989.73 | 11830.25 | 14983.65 | 127.5% (119.0–135.9%) |
| point / point p50_us | 42.41 | 50.25 | 36.53 | 72.7% (71.9–73.6%) |
| point / point p99_us | 134.85 | 198.74 | 145.27 | 74.1% (63.4–84.8%) |
| range / ops/s | 1939.86 | 1448.33 | 1812.38 | 125.0% (118.2–131.9%) |
| range / range p50_us | 192.44 | 367.27 | 262.99 | 71.7% (67.4–76.1%) |
| range / range p99_us | 890.31 | 1400.07 | 863.16 | 64.1% (34.5–93.7%) |
| bucket / ops/s | 1001.54 | 742.54 | 927.14 | 124.9% (124.8–124.9%) |
| bucket / bucket p50_us | 451.90 | 683.87 | 481.89 | 70.5% (70.2–70.7%) |
| bucket / bucket p99_us | 1958.35 | 2321.71 | 1660.74 | 71.5% (71.5–71.6%) |
| update / ops/s | 2008.28 | 1831.54 | 2259.54 | 131.8% (94.1–169.6%) |
| update / update p50_us | 393.60 | 447.51 | 397.24 | 89.7% (78.0–101.4%) |
| update / update p99_us | 2049.24 | 2565.74 | 1303.57 | 80.5% (27.3–133.8%) |
| batch-update / ops/s | 627.78 | 808.07 | 722.45 | 89.5% (87.8–91.1%) |
| batch-update / batch-update p50_us | 1236.67 | 949.21 | 980.28 | 103.4% (101.3–105.4%) |
| batch-update / batch-update p99_us | 4872.95 | 3931.62 | 4761.97 | 123.3% (106.4–140.3%) |

Medians over matched repetitions, not a pooled percentile. Wall throughput includes oracle computation.
