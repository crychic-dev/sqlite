// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

// Package queuecdc gives package cdc what it needs of package queue and
// queue does not offer its users. Package queue fills it in as it is
// initialized.
package queuecdc

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Prefix starts the names of the queues of package cdc. queue.New refuses
// such a name, unless given Option.
const Prefix = "cdc:"

// Table is the table of messages of the queues of package cdc: the default
// one of queue.New. Its triggers write to it.
const Table = "_liustack_queue"

// ErrChangesLost is cdc.ErrChangesLost, here so that package queue can give
// it to OnError.
var ErrChangesLost = errors.New("cdc: changes of the table may be lost")

// Config is how a queue of package cdc differs from the others. It has no
// default subscription, keeps its messages for Retain, keeps a message that
// waits however long it waits and every dead message until it expires, and
// counts those that expire for each subscription, which a Consume of the
// subscription gives to OnError. A program does not publish to it.
type Config struct {
	// Gen is the generation of the watch of the table the queue is of, as
	// the column gen of the table of queues has it: the largest ID the
	// table of messages gave as the watch began. A queue whose gen is no
	// longer Gen is no longer watched for this Config: Consume, Follow and
	// Last of it return queue.ErrStopped. Package cdc sets it before it
	// gives the queue to the program.
	Gen int64
	// Check checks that the table is still watched with Gen, and makes its
	// triggers again when they are gone. Consume and Follow run it as they
	// start and each Every. An error under a *Fatal ends them with its Err.
	// Consume gives the others to OnError, and Follow returns them, except
	// one under an *Absent, which it goes on after.
	Check func(ctx context.Context) error
	// Retain is how long the queue keeps its messages (queue.Retain).
	Retain time.Duration
	// DeadFor is how long a dead message is kept from when it died, 30
	// days when 0. Every is how often a process cleans the queue up and
	// checks its table, a minute when 0. Tests make them short.
	DeadFor, Every time.Duration
}

// Fatal is an error of Config.Check that ends Consume and Follow with Err.
type Fatal struct{ Err error }

func (f *Fatal) Error() string { return f.Err.Error() }
func (f *Fatal) Unwrap() error { return f.Err }

// Absent is an error of Config.Check while the table is not there, as
// between the DROP TABLE and the CREATE TABLE of a migration: Consume gives
// Err to OnError, Follow goes on, and both check again after Every.
type Absent struct{ Err error }

func (a *Absent) Error() string { return a.Err.Error() }
func (a *Absent) Unwrap() error { return a.Err }

// Option gives the queue.Option that makes a queue one of package cdc, with
// c, which the queue keeps.
var Option func(c *Config) any

// Ready checks, writing nothing, what queue.New checks of db before it
// writes: a database file opened with github.com/liustack/sqlite, whose
// connections a queue can use.
var Ready func(ctx context.Context, db *sql.DB) error

// SetUp makes in tx what queue.New of the queue name with c makes in the
// database: the tables of the queues when they are not there, and the row
// of the queue. So Watch makes them in the transaction of the triggers,
// and a Watch that fails leaves none of them: queue.New after it finds
// them there, and writes nothing.
var SetUp func(ctx context.Context, tx *sql.Tx, name string, c *Config) error

// LogValues gives the SQL of the values of the columns logged and nonce of a
// message of the queue queue (an expression of SQL), for the INSERT that
// publishes it to a table of messages whose table of queues is queues: as
// the trigger _logged of package queue would set them, and a nonce for
// every message, so that the trigger has nothing to do. Package queue
// publishes with it, and so do the triggers of package cdc, into Table.
func LogValues(queues, queue string) string {
	return `EXISTS (SELECT 1 FROM ` + queues + ` WHERE queue = ` + queue + ` AND (retain > 0 OR no_default)), random()`
}
