// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// drivers are the build tags of bench/, in the order of the table columns.
var drivers = []string{"liustack", "mattn", "modernc", "ncruces"}

// optional are the build tags that run only when -drivers names them:
// turso is not SQLite but a rewrite of it in Rust, so the tables of
// docs/performance/benchmarks.md leave it out.
var optional = []string{"turso"}

// known says t is a build tag of bench/.
func known(t string) bool { return contains(drivers, t) || contains(optional, t) }

// cgo says which drivers need cgo.
var cgo = map[string]bool{"mattn": true}

// A Pair is one line of what a run records about itself.
type Pair struct {
	K string `json:"k"`
	V string `json:"v"`
}

// Meta is what a run records about itself, in order.
type Meta []Pair

func (m Meta) Get(k string) string {
	for _, p := range m {
		if p.K == k {
			return p.V
		}
	}
	return ""
}

func (m *Meta) Set(k, v string) {
	for i, p := range *m {
		if p.K == k {
			(*m)[i].V = v
			return
		}
	}
	*m = append(*m, Pair{k, v})
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	count := fs.Int("count", 6, "rounds: each driver runs every benchmark once per round")
	benchtime := fs.String("benchtime", "1s", "-test.benchtime of each benchmark")
	bench := fs.String("bench", ".", "-test.bench: the benchmarks to run")
	only := fs.String("drivers", strings.Join(drivers, ","), "the drivers, by build tag")
	out := fs.String("out", filepath.Join("results", runtime.GOOS+"-"+runtime.GOARCH), "where the results go")
	buildOnly := fs.Bool("build-only", false, "build and check the test binaries, run nothing")
	noBuild := fs.Bool("no-build", false, "use the test binaries of an earlier -build-only")
	fs.Parse(args)
	tags := strings.Split(*only, ",")
	for _, t := range tags {
		if !known(t) {
			return fmt.Errorf("unknown driver %q (want %s)", t, strings.Join(append(drivers, optional...), ", "))
		}
	}
	bin := filepath.Join(*out, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		return err
	}

	meta := machine()
	meta.Set("count", fmt.Sprint(*count))
	meta.Set("benchtime", *benchtime)
	meta.Set("bench", *bench)
	meta.Set("drivers", strings.Join(tags, ","))
	meta.Set("load_before", loadAverage())

	for _, t := range tags {
		if *noBuild {
			if err := os.WriteFile(filepath.Join(*out, t+".txt"), nil, 0o644); err != nil {
				return err
			}
			continue
		}
		if err := buildDriver(t, bin); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(*out, t+".txt"), nil, 0o644); err != nil {
			return err
		}
	}
	if *buildOnly {
		return nil
	}

	start := time.Now()
	for r := range *count {
		// Each round starts with the next driver, so that none always runs
		// first or always after the same one.
		for i := range tags {
			t := tags[(r+i)%len(tags)]
			logf("round %d/%d: %s", r+1, *count, t)
			var buf bytes.Buffer
			if err := runIn(bin, &buf, "./"+testBin(t, runtime.GOOS), "-test.run=^$", "-test.bench="+*bench,
				"-test.benchmem", "-test.count=1", "-test.benchtime="+*benchtime); err != nil {
				return fmt.Errorf("%s: %w", t, err)
			}
			if err := appendFile(filepath.Join(*out, t+".txt"), buf.Bytes()); err != nil {
				return err
			}
		}
		logf("load average: %s", loadAverage())
	}
	meta.Set("load_after", loadAverage())
	meta.Set("minutes", fmt.Sprintf("%.1f", time.Since(start).Minutes()))
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*out, "meta.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	set, err := summarize(*out, "")
	if err != nil {
		return err
	}
	fmt.Print(renderSet(set, en))
	return nil
}

// machine describes the machine and the code under test.
func machine() Meta {
	var m Meta
	m.Set("date", time.Now().UTC().Format("2006-01-02"))
	commit := strings.TrimSpace(output("git", "rev-parse", "--short", "HEAD"))
	if strings.TrimSpace(output("git", "status", "--porcelain", "--untracked-files=no")) != "" {
		commit += " (with changes not committed)"
	}
	m.Set("commit", commit)
	m.Set("go", strings.TrimPrefix(runtime.Version(), "go"))
	if runtime.GOOS == "windows" {
		m.Set("os", windowsVersion(output("cmd", "/c", "ver"), runtime.GOARCH))
	} else {
		m.Set("os", strings.TrimSpace(output("uname", "-srm")))
	}
	m.Set("cpu", cpuModel())
	m.Set("threads", fmt.Sprint(runtime.NumCPU()))
	if g := os.Getenv("GOMAXPROCS"); g != "" {
		m.Set("gomaxprocs", g)
	} else {
		m.Set("gomaxprocs", fmt.Sprint(runtime.NumCPU()))
	}
	m.Set("modules", strings.Join(strings.Fields(output("go", "list", "-m",
		"github.com/mattn/go-sqlite3", "modernc.org/sqlite", "github.com/ncruces/go-sqlite3",
		"turso.tech/database/tursogo")), " "))
	return m
}

func cpuModel() string {
	if runtime.GOOS == "windows" {
		if s := windowsCPU(output("reg", "query", `HKLM\HARDWARE\DESCRIPTION\System\CentralProcessor\0`, "/v", "ProcessorNameString")); s != "" {
			return s
		}
		return "unknown"
	}
	if s := strings.TrimSpace(output("sysctl", "-n", "machdep.cpu.brand_string")); s != "" {
		return s
	}
	b, _ := os.ReadFile("/proc/cpuinfo")
	for _, l := range strings.Split(string(b), "\n") {
		if k, v, ok := strings.Cut(l, ":"); ok && strings.TrimSpace(k) == "model name" {
			return strings.TrimSpace(v)
		}
	}
	return "unknown"
}

// windowsVersion makes "Windows 10.0.26100.4652 arm64" of what `ver`
// prints, "Microsoft Windows [Version 10.0.26100.4652]".
func windowsVersion(ver, arch string) string {
	s := "Windows"
	if _, after, ok := strings.Cut(ver, "[Version "); ok {
		if v, _, ok := strings.Cut(after, "]"); ok {
			s += " " + v
		}
	}
	return s + " " + arch
}

// windowsCPU is the processor name in what `reg query` prints for
// ProcessorNameString, "" when it is not there.
func windowsCPU(out string) string {
	for _, l := range strings.Split(out, "\n") {
		if _, v, ok := strings.Cut(l, "REG_SZ"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// testBin is the file name of the test binary of driver t on goos.
func testBin(t, goos string) string {
	if goos == "windows" {
		return t + ".test.exe"
	}
	return t + ".test"
}

// loadAverage is the 1, 5 and 15 minute load averages.
func loadAverage() string {
	s := output("uptime")
	if _, after, ok := strings.Cut(s, "load average"); ok {
		after = strings.TrimLeft(after, "s: ")
		return strings.Join(strings.Fields(strings.ReplaceAll(after, ",", " ")), " ")
	}
	return strings.TrimSpace(s)
}

// output is the standard output of a command, "" when it fails.
func output(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return string(b)
}

// runIn runs a command in dir, its standard output into w (or standard
// error when w is nil).
func runIn(dir string, w *bytes.Buffer, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	if w != nil {
		cmd.Stdout = w
	} else {
		cmd.Stdout = os.Stderr
	}
	return cmd.Run()
}

func appendFile(name string, b []byte) error {
	f, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, ">> "+format+"\n", args...)
}

// buildDriver builds the test binary of driver t into bin and checks the
// settings every driver must run with (pragma_test.go), and that a
// benchmark leaves no memory behind for the ones after it (leftover_test.go).
func buildDriver(t, bin string) error {
	logf("build %s", t)
	cmd := exec.Command("go", "test", "-c", "-tags", t, "-o", filepath.Join(bin, testBin(t, runtime.GOOS)), ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED="+map[bool]string{false: "0", true: "1"}[cgo[t]])
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("build %s: %w", t, err)
	}
	if err := runIn(bin, nil, "./"+testBin(t, runtime.GOOS), "-test.count=1", "-test.run=^(TestPragmas|TestReadTxLeavesNoHeap)$"); err != nil {
		return fmt.Errorf("%s: checks: %w", t, err)
	}
	return nil
}
