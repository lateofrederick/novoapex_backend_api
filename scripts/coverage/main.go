// Command coverage checks package-specific statement coverage floors. Generated
// database bindings and test harness code do not dilute core package coverage.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"
)

func main() {
	profile := flag.String("profile", "coverage.out", "Go coverage profile")
	flag.Parse()
	floors := map[string]float64{"internal/auth": 80, "internal/handlers": 75, "internal/workers": 65}
	type counts struct{ total, covered int64 }
	totals := map[string]counts{}
	file, err := os.Open(*profile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "mode:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			fmt.Fprintln(os.Stderr, "invalid coverage profile line:", line)
			os.Exit(1)
		}
		filename, _, ok := strings.Cut(fields[0], ":")
		if !ok {
			fmt.Fprintln(os.Stderr, "missing coverage source location")
			os.Exit(1)
		}
		statements, e1 := strconv.ParseInt(fields[1], 10, 64)
		runs, e2 := strconv.ParseInt(fields[2], 10, 64)
		if e1 != nil || e2 != nil || statements < 0 || runs < 0 {
			fmt.Fprintln(os.Stderr, "invalid coverage counts")
			os.Exit(1)
		}
		pkg := path.Dir(filename)
		for suffix := range floors {
			if strings.HasSuffix(pkg, "/"+suffix) {
				c := totals[suffix]
				c.total += statements
				if runs > 0 {
					c.covered += statements
				}
				totals[suffix] = c
			}
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	failed := false
	for _, pkg := range []string{"internal/auth", "internal/handlers", "internal/workers"} {
		c := totals[pkg]
		var percentage float64
		if c.total > 0 {
			percentage = 100 * float64(c.covered) / float64(c.total)
		}
		fmt.Printf("%s: %.1f%% (minimum %.0f%%)\n", pkg, percentage, floors[pkg])
		if c.total == 0 || percentage < floors[pkg] {
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}
