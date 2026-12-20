package main

import (
	"net/url"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/saturncloud/phoebe/migrations"
)

// An unreachable database makes golang-migrate return an error that quotes the
// whole DSN; the logged message must not contain the password (issue #137).
func TestRedactDSNRemovesPasswordFromOpenError(t *testing.T) {
	for _, pw := range []string{"s3cretPass", `p@ss/w"rd%`} {
		dsn := "postgres://phoebe:" + urlEscape(pw) + "@127.0.0.1:1/phoebe?sslmode=disable&connect_timeout=1"
		src, err := iofs.New(migrations.FS, ".")
		if err != nil {
			t.Fatal(err)
		}
		_, err = migrate.NewWithSourceInstance("iofs", src, migrateDSN(dsn))
		if err == nil {
			t.Fatal("expected an error opening an unreachable database")
		}
		if !strings.Contains(err.Error(), urlEscape(pw)) {
			t.Fatalf("test no longer exercises the leak: golang-migrate error %q lacks the password", err)
		}
		got := redactDSN(err, dsn)
		for _, leak := range []string{pw, urlEscape(pw)} {
			if strings.Contains(got, leak) {
				t.Errorf("password %q leaked in %q", leak, got)
			}
		}
		if !strings.Contains(got, "127.0.0.1:1") {
			t.Errorf("redacted message lost the host: %q", got)
		}
	}
}

func TestRedactDSNWithoutPasswordLeavesMessage(t *testing.T) {
	err := errString("boom postgres://phoebe@h/db")
	if got := redactDSN(err, "postgres://phoebe@h/db"); got != err.Error() {
		t.Errorf("got %q", got)
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func urlEscape(pw string) string { return url.UserPassword("", pw).String()[1:] }
