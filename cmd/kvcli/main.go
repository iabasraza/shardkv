package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "kvstore TCP server address")
	timeout := flag.Duration("timeout", 5*time.Second, "dial timeout")
	flag.Parse()

	conn, err := net.DialTimeout("tcp", *addr, *timeout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect %s: %v\n", *addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	rd := bufio.NewReader(conn)

	// One-shot mode: `kvcli SET greeting "hello world" 30`
	if flag.NArg() > 0 {
		line := formatCommand(flag.Args())
		if err := sendAndPrint(conn, rd, line); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// Interactive REPL mode.
	fmt.Printf("connected to %s (type QUIT or Ctrl-D to exit)\n", *addr)
	in := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("kv> ")
		if !in.Scan() {
			fmt.Println()
			return
		}
		line := strings.TrimSpace(in.Text())
		if line == "" {
			continue
		}
		if err := sendAndPrint(conn, rd, line); err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		if strings.EqualFold(line, "QUIT") {
			return
		}
	}
}

func formatCommand(args []string) string {
	quoted := make([]string, len(args))
	for i, a := range args {
		if strings.ContainsAny(a, " \t\n\"") {
			esc := strings.ReplaceAll(a, `\`, `\\`)
			esc = strings.ReplaceAll(esc, `"`, `\"`)
			esc = strings.ReplaceAll(esc, "\n", `\n`)
			quoted[i] = `"` + esc + `"`
		} else {
			quoted[i] = a
		}
	}
	return strings.Join(quoted, " ")
}

func sendAndPrint(conn net.Conn, rd *bufio.Reader, line string) error {
	if _, err := fmt.Fprintf(conn, "%s\n", line); err != nil {
		return err
	}
	resp, err := rd.ReadString('\n')
	if len(resp) > 0 {
		fmt.Print(resp)
	}
	if err != nil && err != io.EOF {
		return err
	}
	return nil
}
