module github.com/snissn/gomap/TreeDB/experimental/fdwipc

go 1.26.0

require github.com/snissn/gomap v0.0.0

require (
	github.com/buger/jsonparser v1.1.2 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/golang/snappy v0.0.4 // indirect
	github.com/klauspost/cpuid/v2 v2.2.10 // indirect
	github.com/pierrec/lz4/v4 v4.1.22 // indirect
	github.com/snissn/compress v1.18.2-snissn.0.0.20261027080633-b3eec0dfcc70 // indirect
	github.com/snissn/go-crc32-asm v0.0.0-20261024205709-cf438531a0f2 // indirect
	github.com/tidwall/btree v1.8.1 // indirect
	github.com/tidwall/gjson v1.14.3 // indirect
	github.com/tidwall/match v1.1.1 // indirect
	github.com/tidwall/pretty v1.2.0 // indirect
	github.com/tphakala/simd v1.0.22 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	go.mongodb.org/mongo-driver/v2 v2.6.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
)

replace github.com/snissn/gomap => ../upstream

replace github.com/hashicorp/raft => ../upstream/third_party/hashicorp_raft_v1.7.3
