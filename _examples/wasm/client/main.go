//go:build js && wasm

// Command client is the browser half of the WebAssembly example. It connects to the
// server that served its page, emits one event and logs the acknowledgement to the
// browser console.
package main

import (
	"errors"
	"fmt"
	"syscall/js"
	"time"

	"github.com/sshaplygin/go-socket.io/client"
)

func main() {
	// The page sets socketioInitStart before it fetches and compiles this module.
	if start := js.Global().Get("socketioInitStart"); start.Type() == js.TypeNumber {
		fmt.Printf("init_ms=%.1f\n", js.Global().Get("performance").Call("now").Float()-start.Float())
	}
	if err := run(js.Global().Get("location").Get("origin").String()); err != nil {
		panic(err)
	}
	// Returning from main ends the Go program and its connection; keep both for the
	// lifetime of the page.
	select {}
}

func run(origin string) error {
	cl, err := client.New(origin)
	if err != nil {
		return err
	}
	connected := make(chan client.Conn, 1)
	// Reconnection is on: later connects must not block the callback.
	cl.OnConnect(func(c client.Conn) error {
		select {
		case connected <- c:
		default:
		}
		return nil
	})
	cl.OnDisconnect(func(_ client.Conn, reason string) { fmt.Println("disconnect:", reason) })
	// Connect waits for the network: call it from a goroutine, never from a JavaScript
	// callback. main runs on a goroutine.
	if err := cl.Connect(); err != nil {
		return fmt.Errorf("connect %s: %w", origin, err)
	}
	// Connect returns when the namespace CONNECT is sent, not when the server answers.
	var conn client.Conn
	select {
	case conn = <-connected:
	case <-time.After(5 * time.Second):
		return errors.New("no CONNECT within 5 s")
	}
	fmt.Println("connect:", conn.ID())

	acks := make(chan string, 1)
	conn.Emit("echo", "hello from Go", func(reply string) { acks <- reply })
	fmt.Println("emit: echo hello from Go")
	select {
	case reply := <-acks:
		fmt.Println("ack:", reply)
		return nil
	case <-time.After(5 * time.Second):
		return errors.New("no ack within 5 s")
	}
}
