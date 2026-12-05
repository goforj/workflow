module github.com/goforj/workflow/driver/mysql

go 1.26.0

require (
	github.com/DATA-DOG/go-sqlmock v1.5.2
	github.com/go-sql-driver/mysql v1.10.2
	github.com/goforj/workflow v0.1.0-rc.5
)

require filippo.io/edwards25519 v1.2.0 // indirect

replace github.com/goforj/workflow => ../..
