module goforj.dev/workflow/driver/mysql

go 1.26.0

require (
	github.com/DATA-DOG/go-sqlmock v1.5.2
	github.com/go-sql-driver/mysql v1.10.2
	goforj.dev/workflow v0.2.0
)

require filippo.io/edwards25519 v1.2.0 // indirect

replace goforj.dev/workflow => ../..
