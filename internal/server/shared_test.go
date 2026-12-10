package server_test

import (
	"go.majorcontext.com/motte/internal/server/servertest"
)

func shareOf(start backend) backend { return backend(servertest.Share(servertest.Backend(start))) }

func uniqueRepo() string { return servertest.UniqueRepo() }

var (
	sharedSQLiteBackend   = shareOf(sqliteBackend)
	sharedPostgresBackend = shareOf(postgresBackend)
	sharedD1Backend       = shareOf(d1Backend)
	sharedMemBackend      = shareOf(memBackend)
	sharedEvery           = []namedBackend{{"sqlite", sharedSQLiteBackend}, {"postgres", sharedPostgresBackend}, {"d1", sharedD1Backend}, {"mem", sharedMemBackend}}
)
