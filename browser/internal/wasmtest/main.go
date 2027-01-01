// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

//go:build !js

// Command wasmtest runs a test binary built for GOOS=js GOARCH=wasm in a
// classic dedicated Web Worker of headless Chrome or Chromium, as go test
// -exec runs it (make test-browser). CHROME names the browser, or else it is
// the first of google-chrome, google-chrome-stable, chromium and
// chromium-browser on PATH. Each run has a profile of its own, so its origin
// private file system starts empty.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const page = `<!doctype html>
<script>
const worker = new Worker("/boot.js");
worker.onerror = async (e) => {
  await fetch("/out?fd=2", { method: "POST", body: "wasmtest: worker: " + e.message + "\n" });
  await fetch("/exit?code=3", { method: "POST" });
};
</script>
`

// boot runs the test binary in the worker. Its output goes to the runner by
// synchronous requests, so that it arrives in order and before the exit.
const boot = `importScripts("/wasm_exec.js");
const post = (path, body) => {
  const r = new XMLHttpRequest();
  r.open("POST", path, false);
  r.send(body);
};
globalThis.fs.writeSync = (fd, buf) => {
  post("/out?fd=" + fd, buf.slice());
  return buf.length;
};
(async () => {
  const config = await (await fetch("/config")).json();
  const go = new Go();
  go.argv = ["test.wasm", ...config.args];
  go.env = config.env;
  go.exit = (code) => post("/exit?code=" + code, "");
  const { instance } = await WebAssembly.instantiateStreaming(fetch("/test.wasm"), go.importObject);
  await go.run(instance);
})().catch((err) => {
  post("/out?fd=2", "wasmtest: " + String((err && err.stack) || err) + "\n");
  post("/exit?code=3", "");
});
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: wasmtest test.wasm [args]")
		os.Exit(2)
	}
	code, err := run(os.Args[1], os.Args[2:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "wasmtest:", err)
		os.Exit(2)
	}
	os.Exit(code)
}

func run(binary string, args []string) (int, error) {
	browser, err := findBrowser()
	if err != nil {
		return 0, err
	}
	goroot, err := exec.Command("go", "env", "GOROOT").Output()
	if err != nil {
		return 0, fmt.Errorf("go env GOROOT: %w", err)
	}
	wasmExec := filepath.Join(strings.TrimSpace(string(goroot)), "lib", "wasm", "wasm_exec.js")
	config, err := json.Marshal(map[string]any{"args": args, "env": map[string]string{}})
	if err != nil {
		return 0, err
	}

	exit := make(chan int, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		io.WriteString(w, page)
	})
	mux.HandleFunc("GET /boot.js", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		io.WriteString(w, boot)
	})
	mux.HandleFunc("GET /wasm_exec.js", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		http.ServeFile(w, r, wasmExec)
	})
	mux.HandleFunc("GET /test.wasm", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/wasm")
		http.ServeFile(w, r, binary)
	})
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(config)
	})
	mux.HandleFunc("POST /out", func(w http.ResponseWriter, r *http.Request) {
		out := os.Stdout
		if r.URL.Query().Get("fd") == "2" {
			out = os.Stderr
		}
		io.Copy(out, r.Body)
	})
	mux.HandleFunc("POST /exit", func(w http.ResponseWriter, r *http.Request) {
		code, err := strconv.Atoi(r.URL.Query().Get("code"))
		if err != nil {
			code = 3
		}
		select {
		case exit <- code:
		default:
		}
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	defer srv.Close()

	profile, err := os.MkdirTemp("", "wasmtest-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(profile)
	var browserLog strings.Builder
	cmd := exec.Command(browser, "--headless=new", "--no-first-run", "--no-default-browser-check",
		"--disable-gpu", "--disable-extensions", "--user-data-dir="+profile, "http://"+ln.Addr().String()+"/")
	cmd.Stdout, cmd.Stderr = &browserLog, &browserLog
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	defer func() {
		cmd.Process.Kill()
		<-exited
	}()

	select {
	case code := <-exit:
		return code, nil
	case err := <-exited:
		exited <- err
		return 0, fmt.Errorf("%s exited before the tests did: %v\n%s", browser, err, browserLog.String())
	case <-time.After(timeout(args)):
		return 0, errors.New("the tests did not finish in time")
	}
}

// timeout is a minute past the test binary's own -test.timeout.
func timeout(args []string) time.Duration {
	d := 10 * time.Minute
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, "-test.timeout="); ok {
			if t, err := time.ParseDuration(v); err == nil && t > 0 {
				d = t
			}
		}
	}
	return d + time.Minute
}

func findBrowser() (string, error) {
	if b := os.Getenv("CHROME"); b != "" {
		return b, nil
	}
	for _, name := range []string{"google-chrome", "google-chrome-stable", "chromium", "chromium-browser"} {
		if p, err := exec.LookPath(name); err == nil {
			return p, nil
		}
	}
	return "", errors.New("no Chrome or Chromium on PATH: set CHROME to one")
}
