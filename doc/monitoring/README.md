# Velo Monitoring

Velo exposes Prometheus-formatted metrics over its HTTP listener (same port as RESP, default `7379`):

- **Global metrics**: `http://127.0.0.1:7379/?metrics`
- **Per-slot metrics**: `http://127.0.0.1:7379/?manage&slot&<slotIndex>&view-metrics`

Pre-built Grafana dashboard JSON files are available under [`doc/metrics/`](../metrics/):

- [`velo-global.json`](../metrics/velo-global.json)
- [`velo-slot-behavior.json`](../metrics/velo-slot-behavior.json)
- [`velo-slot-capacity.json`](../metrics/velo-slot-capacity.json)
- [`Velo-Overview-20250512.json`](../metrics/Velo-Overview-20250512.json)

## Sample Metrics Data

The samples below were collected at the end of the `2x4` cold-read benchmark (4 slots, 4M unique keys, 256B values with `--faker-text-data`, commit `9e94a6d0`). See [doc/performance/README.md](../performance/README.md) for full benchmark context.

### Global Metrics (`http://127.0.0.1:7379/?metrics`)

```prometheus
# Process & JVM
process_cpu_seconds_total 163.41
process_open_fds 296.0
process_max_fds 1048576.0
process_virtual_memory_bytes 1.626873856E11
process_resident_memory_bytes 9.433300992E9
jvm_memory_bytes_used{area="heap",} 2.791309312E9
jvm_memory_bytes_used{area="nonheap",} 5.8349776E7
jvm_buffer_pool_used_bytes{pool="direct",} 1.4700576E7
jvm_buffer_pool_capacity_bytes{pool="direct",} 1.4700576E7
jvm_gc_collection_seconds_count{gc="ZGC Minor Cycles",} 39.0
jvm_gc_collection_seconds_sum{gc="ZGC Minor Cycles",} 9.404
jvm_gc_collection_seconds_count{gc="ZGC Minor Pauses",} 118.0
jvm_gc_collection_seconds_sum{gc="ZGC Minor Pauses",} 0.0
jvm_gc_collection_seconds_count{gc="ZGC Major Cycles",} 8.0
jvm_gc_collection_seconds_sum{gc="ZGC Major Cycles",} 5.862
jvm_gc_collection_seconds_count{gc="ZGC Major Pauses",} 39.0
jvm_gc_collection_seconds_sum{gc="ZGC Major Pauses",} 0.0

# Request latency & counts (no CKMS quantile series after 587c0462)
request_time_count{command="set",} 4948568.0
request_time_sum{command="set",} 23.12341929299981
request_time_count{command="get",} 9485128.0
request_time_sum{command="get",} 48.86917053000047
request_time_count{command="manage",} 4.0
request_time_sum{command="manage",} 6.2339519999999995

# Key analysis
key_analysis_all_key_count{slot="-1",} 49486.0
key_analysis_add_count{slot="-1",} 49486.0

# Per-slot-worker compression stats (slot_worker_0 shown; 1..3 follow the same shape)
slot_raw_count{name="slot_worker_0",} 995.0
slot_compressed_count{name="slot_worker_0",} 1234335.0
slot_total_input_length{name="slot_worker_0",} 1.5812224E8
slot_compressed_total_length{name="slot_worker_0",} 1.23182742E8
slot_compression_ratio{name="slot_worker_0",} 0.7790348909805477
slot_compressed_cost_time_total_ms{name="slot_worker_0",} 1933.644
slot_compressed_cost_time_avg_us{name="slot_worker_0",} 1.5665471691234552
slot_decompressed_count{name="slot_worker_0",} 2367204.0
slot_decompressed_cost_time_total_ms{name="slot_worker_0",} 1609.799391
slot_decompressed_cost_time_avg_ns{name="slot_worker_0",} 680.0425273867398
```

### Per-Slot Metrics (`http://127.0.0.1:7379/?manage&slot&0&view-metrics`)

```prometheus
# Capacity & segment layout
chunk_current_segment_index{slot="0"} 41005.0
chunk_max_segment_index{slot="0"} 1048575.0
chunk_segment_used_count{slot="0"} 41005.0
chunk_segment_reusable_count{slot="0"} 1007571.0
chunk_segment_fill_rate{slot="0"} 0.03910541534423828
chunk_disk_usage{slot="0"} 1.81587968E8
chunk_persist_call_count_total{slot="0"} 8197.0
chunk_persist_cv_count_avg{slot="0"} 121.91265096986703
chunk_persist_cv_count_total{slot="0"} 999318.0
chunk_update_pvm_batch_cost_time_avg_us{slot="0"} 87.85092106868366
chunk_update_pvm_batch_cost_time_total_us{slot="0"} 720114.0
key_loader_bucket_count{slot="0"} 262144.0
key_loader_disk_usage{slot="0"} 1.074528256E9
persist_key_count{slot="0"} 999318.0
wal_disk_usage{slot="0"} 5.36870912E8
wal_key_count{slot="0"} 210226.0
slot_last_seq{slot="0"} 4.083342463782093E17

# Cache hit rates
slot_kv_lru_current_count_total{slot="0"} 98304.0
slot_kv_lru_cv_encoded_length_avg{slot="0"} 131.8188837971265
slot_kv_lru_hit_ratio{slot="0"} 0.10707986838736594
slot_kv_lru_hit_total{slot="0"} 225855.0
slot_kv_lru_miss_total{slot="0"} 1883365.0
slot_kv_wal_cv_encoded_length_avg{slot="0"} 131.79792546913384
slot_kv_wal_hit_total{slot="0"} 260107.0

# Chunk FD I/O (fd_c_0)
fd_c_0_read_bytes_total{slot="0"} 7.71426304E9
fd_c_0_read_count_total{slot="0"} 1883365.0
fd_c_0_read_time_avg_us{slot="0"} 0.42844217663596806
fd_c_0_read_time_total_us{slot="0"} 806913.0
fd_c_0_write_bytes_total{slot="0"} 1.6795648E8
fd_c_0_write_count_total{slot="0"} 16432.0
fd_c_0_write_index{slot="0"} 1.6795648E8
fd_c_0_write_time_avg_us{slot="0"} 2.0374878286270692
fd_c_0_write_time_total_us{slot="0"} 33480.0

# Key-bucket FD I/O & KeyBucket LRU (fd_k_0)
fd_k_0_lru_hit_counter{slot="0"} 1632716.0
fd_k_0_lru_miss_counter{slot="0"} 252920.0
fd_k_0_read_bytes_total{slot="0"} 1.91184896E9
fd_k_0_read_count_total{slot="0"} 259029.0
fd_k_0_read_time_avg_us{slot="0"} 1.1768566453949172
fd_k_0_read_time_total_us{slot="0"} 304840.0
fd_k_0_write_bytes_total{slot="0"} 1.074397184E9
fd_k_0_write_count_total{slot="0"} 8197.0
fd_k_0_write_index{slot="0"} 1.073741824E9
fd_k_0_write_time_avg_us{slot="0"} 9.380627058680005
fd_k_0_write_time_total_us{slot="0"} 76893.0
fd_k_0_after_read_compress_count_total{slot="0"} 251482.0
fd_k_0_after_read_compress_ratio{slot="0"} 0.04122546990658128
fd_k_0_after_read_compress_time_avg_us{slot="0"} 4.032996397356471
fd_k_0_after_read_compress_time_total_us{slot="0"} 1014226.0
fd_k_0_after_lru_read_decompress_time_avg_us{slot="0"} 0.8133202590040154
fd_k_0_after_lru_read_decompress_time_total_us{slot="0"} 1327921.0
```
