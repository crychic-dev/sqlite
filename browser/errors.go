// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package browser

import (
	"errors"

	"github.com/liustack/sqlite/browser/internal/wire"
)

// ErrBusy is what Open returns while another tab or worker of the origin
// holds a file of the database.
var ErrBusy = errors.New("sqlite: another tab or worker holds the database")

// An Error is a failure SQLite reported, the same type as remote.Error.
type Error = wire.Error

// A Port carries messages between a page and the worker that serves its
// databases, in order, as nsgo's web.Port does.
type Port = wire.Port
