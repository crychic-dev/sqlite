// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT

//go:build (linux || darwin || windows) && (amd64 || arm64)

package csqlite

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"hash"
)

// The operations of host_sqlcipher (engine/crypto_host.c).
const (
	cryptoRandom = 1
	cryptoHMAC   = 2
	cryptoKDF    = 3
	cryptoCipher = 4
)

// SQLCipher's algorithm numbers (sqlcipher.h), for HMAC and PBKDF2 alike.
func sqlcipherHash(alg int) func() hash.Hash {
	switch alg {
	case 0:
		return sha1.New
	case 1:
		return sha256.New
	case 2:
		return sha512.New
	}
	return nil
}

// SetKey passes SQLCipher's raw-key literal directly to the codec, not the SQL parser.
func (c *Conn) SetKey(key *[32]byte) error {
	a := c.args()
	const size = 67
	p := a.space(size + 1)
	buf := bytesAt(p, size+1)
	defer clear(buf)
	copy(buf, "x'")
	hex.Encode(buf[2:66], key[:])
	buf[66], buf[67] = '\'', 0
	return c.err(int(sqlite3_key(a.top, c.db, p, size)))
}

// host_sqlcipher runs one primitive of the SQLCipher provider in Go. a is a
// struct host_crypto_args: five pointers, then six ints.
func host_sqlcipher(sp, op, a uintptr) (ret uintptr) {
	defer failWith(sp, &ret, sqliteError)
	f := bytesAt(a, 64)
	ptr := func(off int) uintptr { return uintptr(binary.LittleEndian.Uint64(f[off:])) }
	num := func(off int) int { return int(int32(binary.LittleEndian.Uint32(f[off:]))) }
	key, in, in2, out, aux := ptr(0), ptr(8), ptr(16), ptr(24), ptr(32)
	keySz, inSz, in2Sz, alg, work, outSz := num(40), num(44), num(48), num(52), num(56), num(60)
	switch i32(op) {
	case cryptoRandom:
		if _, err := rand.Read(bytesAt(out, outSz)); err != nil {
			return sqliteError
		}
	case cryptoHMAC:
		h := sqlcipherHash(alg)
		if h == nil {
			return sqliteError
		}
		m := hmac.New(h, bytesAt(key, keySz))
		m.Write(bytesAt(in, inSz))
		if in2 != 0 && in2Sz > 0 {
			m.Write(bytesAt(in2, in2Sz))
		}
		copy(bytesAt(out, m.Size()), m.Sum(nil))
	case cryptoKDF:
		h := sqlcipherHash(alg)
		if h == nil {
			return sqliteError
		}
		k, err := pbkdf2.Key(h, string(bytesAt(in, inSz)), bytesAt(aux, in2Sz), work, outSz)
		if err != nil {
			return sqliteError
		}
		copy(bytesAt(out, outSz), k)
		clear(k)
	case cryptoCipher:
		if inSz%aes.BlockSize != 0 {
			return sqliteError
		}
		b, err := aes.NewCipher(bytesAt(key, keySz))
		if err != nil {
			return sqliteError
		}
		iv := bytesAt(aux, aes.BlockSize)
		src, dst := bytesAt(in, inSz), bytesAt(out, inSz)
		if alg == 1 {
			cipher.NewCBCEncrypter(b, iv).CryptBlocks(dst, src)
		} else {
			cipher.NewCBCDecrypter(b, iv).CryptBlocks(dst, src)
		}
	default:
		return sqliteError
	}
	return 0
}
