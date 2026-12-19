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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	cgruntime "github.com/wsq2333/jcellar/pkg/cachegroup/runtime"
)

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintf(os.Stderr, "usage: %s <config.json> <status|ready|drain|reset> <generation>\n", os.Args[0])
		os.Exit(2)
	}
	cfg, err := cgruntime.Load(os.Args[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "jcellar-ctl: %v\n", err)
		os.Exit(1)
	}
	gen, err := strconv.ParseUint(os.Args[3], 10, 64)
	if err != nil {
		fmt.Fprintf(os.Stderr, "jcellar-ctl: invalid generation: %v\n", err)
		os.Exit(2)
	}
	result, err := cfg.NodeCommand(context.Background(), os.Args[2], gen)
	if encErr := json.NewEncoder(os.Stdout).Encode(result); encErr != nil {
		fmt.Fprintf(os.Stderr, "jcellar-ctl: %v\n", encErr)
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "jcellar-ctl: %v\n", err)
		os.Exit(1)
	}
}
