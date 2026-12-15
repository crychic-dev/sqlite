// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package capture

// moveFS renames from to to, which must not be taken: MoveFileEx without
// MOVEFILE_REPLACE_EXISTING (keepFS).
func moveFS(from, to string) error { return keepFS(from, to) }
