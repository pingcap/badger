module github.com/pingcap/badger

go 1.13

require (
	github.com/benbjohnson/clock v1.3.0 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.1.2
	github.com/coocood/bbloom v0.0.0-20190830030839-58deb6228d64
	github.com/coocood/rtutil v0.0.0-20190304133409-c84515f646f2
	github.com/dgryski/go-farm v0.0.0-20240924180020-3414d57e47da
	github.com/dustin/go-humanize v1.0.0
	github.com/gogo/protobuf v1.2.1 // indirect
	github.com/golang/protobuf v1.3.1
	github.com/golang/snappy v0.0.1
	github.com/google/go-cmp v0.3.1 // indirect
	github.com/klauspost/compress v1.9.5
	github.com/klauspost/cpuid v1.2.1
	github.com/matttproud/golang_protobuf_extensions v1.0.1 // indirect
	github.com/ncw/directio v1.0.4
	github.com/pingcap/errors v0.11.4
	github.com/pingcap/log v1.1.0
	github.com/prometheus/client_golang v0.9.0
	github.com/prometheus/client_model v0.0.0-20180712105110-5c3871d89910 // indirect
	github.com/prometheus/common v0.0.0-20181020173914-7e9e6cabbd39 // indirect
	github.com/prometheus/procfs v0.0.0-20181005140218-185b4288413d // indirect
	github.com/spf13/cobra v0.0.5
	github.com/stretchr/testify v1.7.0
	go.uber.org/multierr v1.8.0 // indirect
	go.uber.org/zap v1.21.0
	golang.org/x/net v0.17.0 // indirect
	golang.org/x/sys v0.13.0
	golang.org/x/time v0.0.0-20181108054448-85acf8d2951c
	gopkg.in/check.v1 v1.0.0-20190902080502-41f04d3bba15 // indirect
)

// this fork has some performance tweak (e.g. surf package's test time, 600s -> 100s)
replace github.com/stretchr/testify => github.com/bobotu/testify v1.3.1-0.20190730155233-067b303304a8
