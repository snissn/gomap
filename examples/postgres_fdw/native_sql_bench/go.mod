module github.com/snissn/gomap/examples/postgres_fdw/native_sql_bench

go 1.26.0

require github.com/snissn/gomap v0.0.0

require (
	github.com/andybalholm/brotli v1.3.0 // indirect
	github.com/axiomhq/simd-go v0.0.0-20260109224133-a87ae27ede09 // indirect
	github.com/buger/jsonparser v1.1.2 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/minio/minlz v1.3.3-0.20261207155419-ea216686b5de // indirect
	github.com/parquet-go/bitpack v1.1.1 // indirect
	github.com/parquet-go/jsonlite v1.5.7 // indirect
	github.com/parquet-go/parquet-go v0.33.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.36-0.20261212211254-8812da3e29e4 // indirect
	github.com/snissn/compress v1.20.5-snissn.1 // indirect
	github.com/snissn/go-crc32-asm v0.0.0-20261024205709-cf438531a0f2 // indirect
	github.com/tidwall/btree v1.8.1 // indirect
	github.com/tidwall/gjson v1.14.3 // indirect
	github.com/tidwall/match v1.1.1 // indirect
	github.com/tidwall/pretty v1.2.0 // indirect
	github.com/tphakala/simd v1.0.22 // indirect
	github.com/twpayne/go-geom v1.6.1 // indirect
	github.com/zeebo/xxh3 v1.1.1-0.20261202184556-c6fdb4dbc380 // indirect
	go.mongodb.org/mongo-driver/v2 v2.6.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/snissn/gomap => ../../..

replace github.com/hashicorp/raft => ../../../third_party/hashicorp_raft_v1.7.3
