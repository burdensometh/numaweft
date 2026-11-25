package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"numaweft/service"
)

func main() {
	input := flag.String("input", "-", "JSONL input path or - for stdin")
	pretty := flag.Bool("pretty", false, "indent JSON responses")
	flag.Parse()
	var rd io.Reader = os.Stdin
	if *input != "-" {
		f, err := os.Open(*input)
		if err != nil {
			fatal(err)
		}
		defer f.Close()
		rd = f
	}
	router := service.NewRouter()
	scanner := bufio.NewScanner(rd)
	scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)
	enc := json.NewEncoder(os.Stdout)
	if *pretty {
		enc.SetIndent("", "  ")
	}
	line := 0
	for scanner.Scan() {
		line++
		b := scanner.Bytes()
		if len(b) == 0 {
			continue
		}
		var q service.Request
		if err := json.Unmarshal(b, &q); err != nil {
			_ = enc.Encode(service.Response{Op: "decode", OK: false, Error: fmt.Sprintf("line %d: %v", line, err)})
			continue
		}
		if err := enc.Encode(router.Handle(q)); err != nil {
			fatal(err)
		}
	}
	if err := scanner.Err(); err != nil {
		fatal(err)
	}
}
func fatal(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
