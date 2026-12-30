// Package storetest gives each test its own PostgreSQL schema.
package storetest

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"jobrunner/internal/store"
)

// New creates a throwaway schema on the server in JR_TEST_DATABASE_URL and
// returns a migrated Store plus a URL that points at that schema. Without the
// variable the test is skipped, except in CI, where a silent skip would hide a
// broken setup.
func New(t testing.TB) (*store.Store, string) {
	t.Helper()
	admin := os.Getenv("JR_TEST_DATABASE_URL")
	if admin == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("JR_TEST_DATABASE_URL must be set in CI")
		}
		t.Skip("set JR_TEST_DATABASE_URL to run tests that need PostgreSQL")
	}
	name := "jrtest_" + store.NewToken()[3:19]
	run := func(sql string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, admin)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		_, err = conn.Exec(ctx, sql)
		return err
	}
	if err := run("CREATE SCHEMA " + name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := store.Open(ctx, u.String(), 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		st.Close()
		if err := run("DROP SCHEMA " + name + " CASCADE"); err != nil {
			t.Log(err)
		}
	})
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return st, u.String()
}
