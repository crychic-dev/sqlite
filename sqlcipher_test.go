// SPDX-License-Identifier: MIT

package sqlite

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

func TestInteropSQLCipher(t *testing.T) {
	shell := os.Getenv("SQLCIPHER")
	if shell == "" {
		if os.Getenv("SQLCIPHER_REQUIRED") != "" {
			t.Fatal("SQLCIPHER_REQUIRED is set, but SQLCIPHER is empty")
		}
		t.Skip("set SQLCIPHER to the sqlcipher shell")
	}
	key := bytes.Repeat([]byte{0x5a}, 32)
	hexKey := hex.EncodeToString(key)
	runCLI := func(dbPath, script string) string {
		t.Helper()
		cmd := exec.Command(shell, "-bail", dbPath)
		cmd.Stdin = strings.NewReader(fmt.Sprintf(".output %s\nPRAGMA key = \"x'%s'\";\n.output stdout\n%s\n", os.DevNull, hexKey, script))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("sqlcipher failed: %v\n%s", err, out)
		}
		return strings.TrimSpace(string(out))
	}

	t.Run("go-to-cli", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "from-go.db")
		db, err := OpenEncrypted("file:"+path+"?_pragma=journal_mode(WAL)", key)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec("CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'hello'), (2, '中文加密测试');"); err != nil {
			db.Close()
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
		got := runCLI(path, "SELECT id || ':' || body FROM notes ORDER BY id;")
		want := "1:hello\n2:中文加密测试"
		if got != want {
			t.Fatalf("cli read %q, want %q", got, want)
		}
		if check := runCLI(path, "PRAGMA cipher_integrity_check;"); check != "" {
			t.Fatalf("cli cipher_integrity_check reported %q", check)
		}
	})

	t.Run("cli-to-go", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "from-cli.db")
		runCLI(path, "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'cli'), (2, '跨实现互读');")
		if plain, err := Open(path); err == nil {
			plain.Close()
			t.Fatal("opened cli-encrypted database without key")
		}
		if wrong, err := OpenEncrypted(path, make([]byte, 32)); err == nil {
			wrong.Close()
			t.Fatal("opened cli-encrypted database with wrong key")
		}
		db, err := OpenEncrypted(path, key)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var b1, b2 string
		if err = db.QueryRow("SELECT body FROM notes WHERE id = 1").Scan(&b1); err != nil || b1 != "cli" {
			t.Fatalf("row 1: %q, %v", b1, err)
		}
		if err = db.QueryRow("SELECT body FROM notes WHERE id = 2").Scan(&b2); err != nil || b2 != "跨实现互读" {
			t.Fatalf("row 2: %q, %v", b2, err)
		}
		rows, err := db.Query("PRAGMA cipher_integrity_check")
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
	})
}
