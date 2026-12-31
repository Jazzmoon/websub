module github.com/Jazzmoon/websub/storage/sqlite

go 1.26

toolchain go1.26.12

require (
	github.com/Jazzmoon/websub v1.0.3
	github.com/Jazzmoon/websub/storage/storetest v1.0.0
	modernc.org/sqlite v1.54.0
)

require (
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.46.0 // indirect
	modernc.org/libc v1.74.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

// storage/storetest hasn't been tagged yet at the time of this commit.
// Remove this once storage/storetest/v1.0.0 exists, matching the pinned
// version above.
replace github.com/Jazzmoon/websub/storage/storetest => ../storetest
