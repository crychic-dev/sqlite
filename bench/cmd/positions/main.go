// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Command positions times a change to the driver or the engine across code
// layouts, by the protocol of docs/internals/measuring.md. It builds the benchmarks of
// bench/ with the code of the engine moved to 16 layouts, checks each
// binary landed where its layout says, times the binaries in turn and judges
// the result. linux/amd64 only.
//
//	positions build    a binary per layout of one side
//	positions run      time the binaries in turn, round after round
//	positions judge    one side against another, by the protocol
//	positions spread   how far one side moves over the layouts
//	positions addrs    where the sections sit in binaries
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/liustack/sqlite/bench/positions"
)

const usage = `usage: positions build|run|judge|spread|addrs [flags]

  build   build the benchmarks of one side at every layout of the protocol
  run     time the binaries in turn, round after round
  judge   read the records of a run by the protocol of docs/internals/measuring.md
  spread  how far each benchmark of one side moves over the layouts
  addrs   where the sections of the engine sit in binaries

positions COMMAND -h lists the flags of a command.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	args := os.Args[2:]
	switch os.Args[1] {
	case "build":
		err = build(ctx, args)
	case "run":
		err = run(ctx, args)
	case "judge":
		err = judge(args)
	case "spread":
		err = spread(args)
	case "addrs":
		err = addrs(args)
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err == flag.ErrHelp {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "positions:", err)
		os.Exit(1)
	}
}

// list is a flag that can be given more than once.
type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(s string) error { *l = append(*l, s); return nil }

func csv(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	return fs
}

func build(ctx context.Context, args []string) error {
	fs := newFlags("build")
	var o positions.BuildOptions
	pos := fs.String("positions", "protocol", "protocol (16 layouts, docs/internals/measuring.md), quick (4) or a list such as 0.0.0.0.0,16.1024.2080.4080.2048 (FRONT.S0.S1.S2.S3)")
	fs.StringVar(&o.Side, "side", "", "label of this side, such as base or new")
	fs.StringVar(&o.Tree, "tree", "..", "the liustack/sqlite checkout of this side, with its engine generated")
	fs.StringVar(&o.Pkg, "pkg", "bench", "the package whose test binary is built, relative to -tree")
	fs.StringVar(&o.Tags, "tags", "liustack", "build tags")
	fs.StringVar(&o.Out, "out", "", "folder of the binaries (side@layout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var err error
	if o.Positions, err = positions.ParsePositions(*pos); err != nil {
		return err
	}
	return positions.Build(ctx, o, positions.Exec, os.Stdout)
}

func run(ctx context.Context, args []string) error {
	fs := newFlags("run")
	var o positions.RunOptions
	var envs list
	sides, pos := fs.String("sides", "", "comma list: only these sides"), fs.String("positions", "", "comma list: only these layouts")
	fs.StringVar(&o.Bin, "bin", "", "folder of the binaries (side@layout)")
	fs.StringVar(&o.Out, "out", "", "file of records (appended to, so a stopped run goes on)")
	fs.StringVar(&o.Kind, "kind", "run", "label of this measurement in the file")
	fs.IntVar(&o.Rounds, "rounds", 2, "rounds, even: each side meets each other side once in each order every two rounds")
	fs.IntVar(&o.Round0, "round0", 0, "number of the first round, even")
	fs.IntVar(&o.FormalReps, "formal-reps", 3, "blocks of the formal layout in each round")
	fs.StringVar(&o.Parse, "parse", "gobench:ns/op", "gobench:UNIT, the unit of the benchmark lines to read")
	fs.StringVar(&o.Dir, "dir", "", "working folder of the processes")
	fs.Var(&envs, "env", "K=V for the processes (repeatable). They get only HOME, PATH and TMPDIR of this environment besides")
	fs.IntVar(&o.CPU, "cpu", -1, "the timing core, to check that nothing else ran on it (-1: no check)")
	fs.IntVar(&o.Sib, "sib", -1, "its hyperthread sibling, which must stay idle (-1: none)")
	fs.Float64Var(&o.BusyPct, "busy", 5, "percent of busy sibling or other work on the timing core that makes the block run again")
	fs.Float64Var(&o.StealPct, "steal", 1, "percent of steal time on the timing core that makes the block run again")
	fs.IntVar(&o.Tries, "tries", 3, "tries of a disturbed block")
	fs.BoolVar(&o.FreshPages, "fresh-pages", runtime.GOOS == "linux", "before each process, drop the cached pages of its binary and check with mincore that none is left (linux only, on by default there)")
	fs.DurationVar(&o.Timeout, "timeout", 30*time.Minute, "limit of one process")
	if err := fs.Parse(args); err != nil {
		return err
	}
	o.Env, o.Args = envs, fs.Args()
	o.Sides, o.Pos = csv(*sides), csv(*pos)
	if o.Bin == "" || o.Out == "" {
		return fmt.Errorf("-bin and -out are needed")
	}
	return positions.Run(ctx, o, positions.Start, positions.ProcTicks, os.Stdout)
}

func judge(args []string) error {
	fs := newFlags("judge")
	in := fs.String("in", "", "file of records")
	kind := fs.String("kind", "run", "kind to read")
	base := fs.String("base", "", "side that is the base")
	nw := fs.String("new", "", "side compared with it")
	delta := fs.Float64("delta", positions.DefaultDelta, "the regression that matters, as a fraction (0.01 is 1%)")
	alpha := fs.Float64("alpha", positions.DefaultAlpha, "1 - the confidence of the intervals")
	detail := fs.Bool("detail", false, "also each layout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *in == "" || *base == "" || *nw == "" {
		return fmt.Errorf("-in, -base and -new are needed")
	}
	rs, err := positions.ReadRecords(*in)
	if err != nil {
		return err
	}
	m, ok, err := positions.ReadManifest(*in)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%s has no manifest: nothing says what was planned", *in)
	}
	if m.Plan.Kind != *kind {
		return fmt.Errorf("the manifest of %s is of kind %s, not %s", *in, m.Plan.Kind, *kind)
	}
	as, v := positions.Judge(rs, m.Plan, m.Experiment, *base, *nw, m.Plan.FreshPages, *alpha, *delta)
	if len(v.Problems) > 0 {
		for _, p := range v.Problems {
			fmt.Fprintln(os.Stderr, p)
		}
		return fmt.Errorf("%d problems in the records: nothing to judge", len(v.Problems))
	}
	fmt.Printf("%s: %s against %s\n\n", *kind, *nw, *base)
	positions.WriteJudgement(os.Stdout, as, v, *delta, *alpha, *detail)
	return nil
}

func spread(args []string) error {
	fs := newFlags("spread")
	in := fs.String("in", "", "file of records")
	kind := fs.String("kind", "run", "kind to read")
	side := fs.String("side", "", "the side to read")
	detail := fs.Bool("detail", false, "also each layout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *in == "" || *side == "" {
		return fmt.Errorf("-in and -side are needed")
	}
	rs, err := positions.ReadRecords(*in)
	if err != nil {
		return err
	}
	rows, err := positions.Spread(rs, *kind, *side)
	if err != nil {
		return err
	}
	fmt.Printf("%s: %s over the layouts, the median of the processes at each\n\n", *kind, *side)
	positions.WriteSpread(os.Stdout, rows, *detail)
	return nil
}

func addrs(args []string) error {
	fs := newFlags("addrs")
	tree := fs.String("tree", "..", "the liustack/sqlite checkout the binaries were built from")
	if err := fs.Parse(args); err != nil {
		return err
	}
	engine, err := positions.EngineFuncs(filepath.Join(*tree, "internal", "csqlite"))
	if err != nil {
		return err
	}
	fmt.Println("binary\tfirst\tstep\tvm\tvm_body\tlast\trodata")
	for _, b := range fs.Args() {
		l, err := positions.ReadLayout(b, engine)
		if err != nil {
			return err
		}
		s, err := positions.FindSections(l)
		if err != nil {
			return err
		}
		fmt.Printf("%s\t%#x %s\t%#x\t%#x\t%#x\t%#x %s\t%#x\n", b, s.First, s.Pads[0], s.Step, l.VM, l.VMBody, s.Last, s.Pads[3], l.Rodata)
	}
	return nil
}
