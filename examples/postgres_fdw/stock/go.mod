module github.com/snissn/gomap/cmd/experimental/fdwstock

go 1.26.0

require github.com/snissn/gomap v0.0.0

require (
	github.com/armon/go-metrics v0.4.1 // indirect
	github.com/axiomhq/simd-go v0.0.0-20260109224133-a87ae27ede09 // indirect
	github.com/boltdb/bolt v1.3.1 // indirect
	github.com/buger/jsonparser v1.1.2 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/fatih/color v1.13.0 // indirect
	github.com/golang/snappy v0.0.4 // indirect
	github.com/hashicorp/go-hclog v1.6.2 // indirect
	github.com/hashicorp/go-immutable-radix v1.0.0 // indirect
	github.com/hashicorp/go-metrics v0.5.4 // indirect
	github.com/hashicorp/go-msgpack/v2 v2.1.2 // indirect
	github.com/hashicorp/golang-lru v0.5.0 // indirect
	github.com/hashicorp/raft v1.7.3 // indirect
	github.com/hashicorp/raft-boltdb/v2 v2.3.1 // indirect
	github.com/klauspost/compress v1.18.0 // indirect
	github.com/klauspost/cpuid/v2 v2.2.10 // indirect
	github.com/mattn/go-colorable v0.1.13 // indirect
	github.com/mattn/go-isatty v0.0.17 // indirect
	github.com/pierrec/lz4/v4 v4.1.22 // indirect
	github.com/snissn/compress v1.18.2-snissn.0.0.20261203233001-1af3eefefaf5 // indirect
	github.com/snissn/go-crc32-asm v0.0.0-20261024205709-cf438531a0f2 // indirect
	github.com/tidwall/btree v1.8.1 // indirect
	github.com/tidwall/gjson v1.14.3 // indirect
	github.com/tidwall/match v1.1.1 // indirect
	github.com/tidwall/pretty v1.2.0 // indirect
	github.com/tphakala/simd v1.0.22 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	go.etcd.io/bbolt v1.4.3 // indirect
	go.mongodb.org/mongo-driver/v2 v2.6.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
)

replace github.com/snissn/gomap => ../../..

replace github.com/hashicorp/raft => ../../../third_party/hashicorp_raft_v1.7.3
