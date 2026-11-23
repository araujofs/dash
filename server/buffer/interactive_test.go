package buffer

import (
	"bufio"
	"dash/consts"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

var interactive = flag.Bool("interactive", false, "open the interactive buffer test")

// Run: go test ./server/buffer -v -count=1 -args -interactive
func TestBufferInteractive(t *testing.T) {
	if !*interactive {
		t.Skip("use -args -interactive to open the interactive test")
	}
	terminal, err := os.Open("/dev/tty")
	if err != nil {
		t.Fatalf("could not open the terminal: %v", err)
	}
	defer terminal.Close()

	b := &Buffer[string]{}
	help := func() {
		fmt.Println("add <text> | pop | show | fill <1-100> | reset | help | quit")
	}
	itemLabel := func(item *Item[string]) string {
		if item == nil {
			return "nil"
		}
		return fmt.Sprintf("%q (%p)", item.value, item)
	}
	show := func() {
		fmt.Printf("head=%s | tail=%s | count=%d | capacity=%d\n",
			itemLabel(b.head), itemLabel(b.tail), b.len, consts.BUFFER_SIZE)
		seen := make(map[*Item[string]]bool)
		values := []string{}
		for item := b.head; item != nil; item = item.next {
			if seen[item] {
				fmt.Printf("WARNING: cycle detected at %s\n", itemLabel(item))
				break
			}
			seen[item] = true
			values = append(values, fmt.Sprintf("%q", item.value))
		}
		fmt.Printf("Chain: [%s] | reachable items=%d\n", strings.Join(values, " -> "), len(seen))
		if b.len != len(seen) {
			fmt.Println("WARNING: count differs from the number of reachable items")
		}
		if b.len > consts.BUFFER_SIZE {
			fmt.Println("WARNING: count exceeds the configured capacity")
		}
	}
	// A broken buffer may panic. Keep the terminal available for inspection/reset.
	operate := func(action func()) {
		defer func() {
			if problem := recover(); problem != nil {
				fmt.Printf("WARNING: operation panicked: %v\n", problem)
			}
			show()
		}()
		action()
	}

	fmt.Println("Interactive buffer test. Inspect the current buffer state and any inconsistencies.")
	help()
	show()
	scanner := bufio.NewScanner(terminal)
	sequence := 0
	for {
		fmt.Print("buffer> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, " ", 2)
		command, argument := parts[0], ""
		if len(parts) == 2 {
			argument = strings.TrimSpace(parts[1])
		}
		if command != "add" && command != "fill" && argument != "" {
			fmt.Println("This command takes no arguments.")
			continue
		}
		switch command {
		case "add":
			if argument == "" {
				fmt.Println("Usage: add <text>")
				continue
			}
			operate(func() { b.Queue(NewItem(argument)) })
		case "pop":
			operate(func() {
				fmt.Printf("Removed: %s\n", itemLabel(b.Dequeue()))
			})
		case "show":
			show()
		case "fill":
			count, err := strconv.Atoi(argument)
			if err != nil || count < 1 || count > 100 {
				fmt.Println("Usage: fill <1-100>")
				continue
			}
			for range count {
				sequence++
				value := fmt.Sprintf("item-%d", sequence)
				fmt.Printf("Adding %s\n", value)
				operate(func() { b.Queue(NewItem(value)) })
			}
		case "reset":
			b = &Buffer[string]{}
			sequence = 0
			show()
		case "help":
			help()
		case "quit":
			return
		default:
			fmt.Println("Unknown command.")
			help()
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("could not read the terminal: %v", err)
	}
	fmt.Println("\nSession closed (EOF).")
}
