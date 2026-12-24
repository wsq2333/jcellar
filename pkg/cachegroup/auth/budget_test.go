/*
 * Copyright 2026 jcellar contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package auth

import (
	"context"
	"errors"
	"os"
	"testing"

	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestSourceOutcomeClassification(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{nil, "ok"},
		{context.Canceled, "canceled"},
		{cg.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline"},
		{cg.Deadline, "deadline"},
		{errors.Join(cg.SourceError, os.ErrNotExist), "not_found"},
		{cg.Denied, "denied"},
		{cg.Unavailable, "unavailable"},
		{errors.New("other"), "error"},
	}
	for _, tc := range cases {
		if got := sourceOutcome(tc.err); got != tc.want {
			t.Fatalf("sourceOutcome(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}
