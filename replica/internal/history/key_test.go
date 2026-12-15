// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package history

import (
	"errors"
	"strings"
	"testing"
)

var (
	testReplica = ID{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10}
	testLayout  = Layout{Path: "db/app", Replica: testReplica}
)

const rid = "0123456789abcdeffedcba9876543210"

func TestKeysBuild(t *testing.T) {
	cases := []struct {
		got, want string
	}{
		{testLayout.Head(), "db/app/head"},
		{testLayout.L0(1, 2), "db/app/" + rid + "/e/0000000000000001/0/0000000000000002.lsr"},
		{testLayout.File(3, 1, 2, 0x120, 7), "db/app/" + rid + "/e/0000000000000003/1/0000000000000002-0000000000000120.0000000000000007.lsr"},
		{testLayout.File(3, 9, 1, 0xff, 0), "db/app/" + rid + "/e/0000000000000003/9/0000000000000001-00000000000000ff.0000000000000000.lsr"},
		{testLayout.Manifest(2, 0xab), "db/app/" + rid + "/e/0000000000000002/m/00000000000000ab.json"},
		{testLayout.Epochs(), "db/app/" + rid + "/e/"},
		{ProbeKey("db/app", testReplica, ID{15: 1}, ProbeMatchWrong), "db/app/probe/" + rid + ".00000000000000000000000000000001/match-wrong"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("got %s, want %s", c.got, c.want)
		}
	}
}

func TestParseKey(t *testing.T) {
	base := "db/app/" + rid + "/e/"
	good := []struct {
		key  string
		want Key
	}{
		{base + "0000000000000001/0/0000000000000002.lsr", Key{Kind: KeyL0, Epoch: 1, Min: 2, Max: 2}},
		{base + "ffffffffffffffff/0/ffffffffffffffff.lsr", Key{Kind: KeyL0, Epoch: 1<<64 - 1, Min: 1<<64 - 1, Max: 1<<64 - 1}},
		{base + "0000000000000003/1/0000000000000002-0000000000000120.0000000000000007.lsr", Key{Kind: KeyFile, Epoch: 3, Level: 1, Min: 2, Max: 0x120, N: 7}},
		{base + "0000000000000003/2/0000000000000005-0000000000000005.0000000000000000.lsr", Key{Kind: KeyFile, Epoch: 3, Level: 2, Min: 5, Max: 5}},
		{base + "0000000000000003/9/0000000000000001-00000000000000ff.0000000000000001.lsr", Key{Kind: KeyFile, Epoch: 3, Level: 9, Min: 1, Max: 0xff, N: 1}},
		{base + "0000000000000002/m/00000000000000ab.json", Key{Kind: KeyManifest, Epoch: 2, N: 0xab}},
	}
	for _, c := range good {
		got, err := testLayout.Parse(c.key)
		if err != nil {
			t.Errorf("%s: %v", c.key, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: got %+v, want %+v", c.key, got, c.want)
		}
		if back := testLayout.Key(got); back != c.key {
			t.Errorf("%s: built again as %s", c.key, back)
		}
	}

	other := "00000000000000000000000000000001"
	bad := []string{
		"",
		"db/app/head",
		"db/app/probe/" + rid + ".00000000000000000000000000000001/put",
		"db/apps/" + rid + "/e/0000000000000001/0/0000000000000002.lsr",
		"db/" + rid + "/e/0000000000000001/0/0000000000000002.lsr",
		"db/app/" + other + "/e/0000000000000001/0/0000000000000002.lsr",                // another replica
		"db/app/" + strings.ToUpper(rid) + "/e/0000000000000001/0/0000000000000002.lsr", // upper case
		"db/app/" + rid[:31] + "/e/0000000000000001/0/0000000000000002.lsr",
		base + "000000000000001/0/0000000000000002.lsr",   // 15 digits
		base + "00000000000000001/0/0000000000000002.lsr", // 17 digits
		base + "0000000000000000/0/0000000000000002.lsr",  // epoch 0
		base + "0000000000000001/0/0000000000000000.lsr",  // TXID 0
		base + "0000000000000001/0/000000000000000A.lsr",  // upper case
		base + "0000000000000001/0/000000000000000g.lsr",
		base + "0000000000000001/0/0000000000000002.ltx",
		base + "0000000000000001/0/0000000000000002.lsr.tmp",
		base + "0000000000000001/0/0000000000000002",
		base + "0000000000000001/0/0000000000000002-0000000000000002.0000000000000000.lsr", // a merged name at level 0
		base + "0000000000000001/3/0000000000000002-0000000000000003.0000000000000000.lsr", // level 3
		base + "0000000000000001/01/0000000000000002-0000000000000003.0000000000000000.lsr",
		base + "0000000000000001/1/0000000000000003-0000000000000002.0000000000000000.lsr", // min > max
		base + "0000000000000001/1/0000000000000000-0000000000000002.0000000000000000.lsr", // min 0
		base + "0000000000000001/1/0000000000000002-0000000000000003.lsr",
		base + "0000000000000001/1/0000000000000002.lsr",
		base + "0000000000000001/1/0000000000000002-0000000000000003.0000000000000000.json",
		base + "0000000000000001/m/00000000000000ab.lsr",
		base + "0000000000000001/m/00000000000000ab.json/x",
		base + "0000000000000001/m/ab.json",
		base + "0000000000000001/x/0000000000000002.lsr",
		base + "0000000000000001/0/",
		base + "0000000000000001",
		base,
		"db/app/" + rid + "/x/0000000000000001/0/0000000000000002.lsr",
		"/db/app/" + rid + "/e/0000000000000001/0/0000000000000002.lsr",
		"db/app//" + rid + "/e/0000000000000001/0/0000000000000002.lsr",
	}
	for _, k := range bad {
		if got, err := testLayout.Parse(k); !errors.Is(err, ErrKey) {
			t.Errorf("%q: got %+v, %v, want ErrKey", k, got, err)
		}
	}
}

func TestParseProbe(t *testing.T) {
	random := ID{1, 2, 3}
	for _, step := range ProbeSteps {
		k := ProbeKey("db/app", testReplica, random, step)
		r, s, err := ParseProbe("db/app", testReplica, k)
		if err != nil || r != random || s != step {
			t.Errorf("%s: got %v %q %v", k, r, s, err)
		}
	}
	other := ID{9}
	bad := []string{
		"db/app/probe/" + rid + ".01020300000000000000000000000000/other",
		"db/app/probe/" + rid + ".01020300000000000000000000000000/put/x",
		"db/app/probe/" + rid + ".0102030000000000000000000000000/put",
		"db/app/probe/" + rid + ".01020300000000000000000000000000",
		"db/app/probe/" + rid + "01020300000000000000000000000000/put",
		"db/app/probe/" + other.String() + ".01020300000000000000000000000000/put",
		"db/app/probe/x/" + rid + ".01020300000000000000000000000000/put",
		"db/app/x/probe/" + rid + ".01020300000000000000000000000000/put",
		"db/app/" + rid + "/e/0000000000000001/0/0000000000000002.lsr",
	}
	for _, k := range bad {
		if _, _, err := ParseProbe("db/app", testReplica, k); !errors.Is(err, ErrKey) {
			t.Errorf("%q: %v, want ErrKey", k, err)
		}
	}
}

func TestIDText(t *testing.T) {
	if testReplica.String() != rid {
		t.Fatalf("String %s", testReplica)
	}
	for _, s := range []string{rid, "00000000000000000000000000000000"} {
		var id ID
		if err := id.UnmarshalText([]byte(s)); err != nil || id.String() != s {
			t.Errorf("%s: %v %v", s, id, err)
		}
	}
	for _, s := range []string{"", strings.ToUpper(rid), rid[:31], rid + "0", "g" + rid[1:]} {
		var id ID
		if err := id.UnmarshalText([]byte(s)); err == nil {
			t.Errorf("%q taken", s)
		}
	}
}

// TestLogKeys: the log of a replica is <path>/<replica>/log/<seq>, one key
// for each sequence number from 1, shared by every epoch. Only the keys
// Log gives parse as log keys.
func TestLogKeys(t *testing.T) {
	logs := "db/app/" + rid + "/log/"
	if got := testLayout.Logs(); got != logs {
		t.Fatalf("Logs %s, want %s", got, logs)
	}
	for _, c := range []struct {
		seq  uint64
		want string
	}{
		{1, logs + "0000000000000001"},
		{0x1234, logs + "0000000000001234"},
		{1<<64 - 1, logs + "ffffffffffffffff"},
	} {
		key := testLayout.Log(c.seq)
		if key != c.want {
			t.Errorf("Log(%d) %s, want %s", c.seq, key, c.want)
		}
		k, err := testLayout.Parse(key)
		if err != nil || k != (Key{Kind: KeyLog, Seq: c.seq}) {
			t.Errorf("%s: got %+v, %v", key, k, err)
		}
		if back := testLayout.Key(k); back != key {
			t.Errorf("%s: built again as %s", key, back)
		}
	}
	if s := (Key{Kind: KeyLog, Seq: 0x20}).String(); s != "log/32" {
		t.Errorf("String %q", s)
	}
	other := "00000000000000000000000000000001"
	for _, key := range []string{
		logs + "0000000000000000", // sequence numbers start at 1
		logs + "000000000000001",  // 15 digits
		logs + "00000000000000001",
		logs + "000000000000000A", // upper case
		logs + "000000000000000g",
		logs + "0000000000000001.lsr",
		logs + "0000000000000001/",
		logs + "0000000000000001/x",
		logs,
		"db/app/" + rid + "/log",
		"db/app/" + other + "/log/0000000000000001", // another replica
		"db/apps/" + rid + "/log/0000000000000001",
		"db/app/" + rid + "/logs/0000000000000001",
		"db/app/" + rid + "/e/log/0000000000000001",
	} {
		if got, err := testLayout.Parse(key); !errors.Is(err, ErrKey) {
			t.Errorf("%q: got %+v, %v, want ErrKey", key, got, err)
		}
	}
	// The log is not under the epochs, so the sweep of the epochs, which
	// lists Epochs, never meets a log key.
	if strings.HasPrefix(testLayout.Log(1), testLayout.Epochs()) {
		t.Errorf("log key %s under %s", testLayout.Log(1), testLayout.Epochs())
	}
}
