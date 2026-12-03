module github.com/goforj/workflow/examples

go 1.26.0

require (
	github.com/goforj/workflow v0.1.0
	github.com/goforj/workflow/driver/sqlite v0.1.0
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/goforj/queue v0.2.2
	github.com/goforj/workflow/adapter/queue v0.1.0
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/sys v0.49.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
	modernc.org/sqlite v1.63.0 // indirect
)

replace github.com/goforj/workflow => ..

replace github.com/goforj/workflow/driver/sqlite => ../driver/sqlite

replace github.com/goforj/workflow/adapter/queue => ../adapter/queue
