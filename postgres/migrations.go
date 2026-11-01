package postgres

import "embed"

const (
	// MigrationsDir is the directory of [Migrations] that holds the goose files.
	MigrationsDir = "migrations"
	// SchemaVersionTable is the goose version table. It keeps the name the deployed
	// notifier-service already uses, so applying these files to its database finds the
	// history in place and re-runs nothing.
	SchemaVersionTable = "notifier_service_schema_version"
)

// Migrations holds the forward-only goose files under migrations/.
//
//go:embed migrations/*.sql
var Migrations embed.FS
