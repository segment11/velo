# Velo performance test

For repeatable end-to-end benchmarks (warm-WAL and cold-read modes, HTTP metrics collection, and JFR profiling), see [e2e_bench_guide.md](./e2e_bench_guide.md) and [scripts/perf/bench_e2e.sh](../../scripts/perf/bench_e2e.sh).

## Environment

- CPU: Intel(R) Core(TM) i5-10400 CPU @ 2.90GHz
- Memory: Speed: 2667 MT/s, Type: DDR4, Size: 16GB
- SSD: Samsung SSD 970 EVO Plus 500GB, fio 4k random read 230K IOPS
- OS: Ubuntu 20.04.3 LTS

TIPS: Use fio to test your disk performance, for example:

```shell
fio --name=randread --ioengine=libaio --iodepth=32 --rw=randread --bs=4k --direct=1 --size=1G --numjobs=1 --runtime=60
```

## Perf CPU Flame Graphs

- get: [arthas-profiler-get-20260203.html](./arthas-profiler-get-20260203.html)
- set: [arthas-profiler-set-20260203.html](./arthas-profiler-set-20260203.html)
