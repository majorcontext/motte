package testserver_test

import (
	"os"
	"testing"

	"go.majorcontext.com/motte/testserver"
)

func TestMain(m *testing.M) { os.Exit(testserver.Shared(m)) }
