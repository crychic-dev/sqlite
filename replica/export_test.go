// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package replica

// SyncNow stages and uploads what db committed up to now (syncDB), for the
// tests of package replica_test, as a program that waits for the store
// before it goes on would with SyncCommit.
var SyncNow = syncDB
