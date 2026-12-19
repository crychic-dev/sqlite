// SPDX-License-Identifier: MIT

package sqlite

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestEncryptedPool(t *testing.T) {
	path := filepath.Join(t.TempDir(), "messages.db")
	key := bytes.Repeat([]byte{0x45}, 32)
	original := bytes.Clone(key)
	db, err := OpenEncrypted("file:"+path+"?_pragma=journal_mode(WAL)", key)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	clear(key)
	first, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	var connector *Connector
	if err = first.Raw(func(dc any) error { connector = dc.(*conn).connector; return nil }); err != nil {
		t.Fatal(err)
	}
	const marker = "synthetic encrypted message"
	if _, err = first.ExecContext(t.Context(), "CREATE TABLE m(body TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err = first.ExecContext(t.Context(), "INSERT INTO m VALUES (?)", marker); err != nil {
		t.Fatal(err)
	}
	// Holding first forces the pool to install the key on a second connection.
	var body string
	if err = db.QueryRow("SELECT body FROM m").Scan(&body); err != nil || body != marker {
		t.Fatal(body, err)
	}
	wal, err := os.ReadFile(path + "-wal")
	if err != nil || len(wal) <= 32 || bytes.Contains(wal, []byte(marker)) {
		t.Fatalf("invalid encrypted WAL: %d bytes, %v", len(wal), err)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if *connector.databaseKey != [32]byte{} {
		t.Fatal("pool retained key after close")
	}
	if dc, err := connector.Connect(t.Context()); err == nil {
		dc.Close()
		t.Fatal("closed connector reused")
	}
	if plain, err := Open(path); err == nil {
		plain.Close()
		t.Fatal("encrypted database opened without a key")
	}
	for _, bad := range [][]byte{nil, original[:31], make([]byte, 32)} {
		if wrong, err := OpenEncrypted(path, bad); err == nil {
			wrong.Close()
			t.Fatal("accepted invalid key")
		}
	}
	if wrong, err := OpenEncrypted("file:"+path+"?_pragma=journal_mode", make([]byte, 32)); err == nil {
		wrong.Close()
		t.Fatal("accepted wrong key with automatic WAL disabled")
	}
	reopened, err := OpenEncrypted(path, original)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err = reopened.QueryRow("SELECT body FROM m").Scan(&body); err != nil || body != marker {
		t.Fatal(body, err)
	}
	rows, err := reopened.Query("PRAGMA cipher_integrity_check")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Fatal("cipher_integrity_check reported invalid pages")
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
}
