// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var testCreds = Static(Credentials{AccessKeyID: "AKID", SecretAccessKey: "SECRET"})

func TestNewChecksEndpoint(t *testing.T) {
	for _, tc := range []struct {
		endpoint  string
		allowHTTP bool
		bucket    string
		ok        bool
		host      string // with the bucket when it goes in the host
	}{
		{"https://s3.us-east-1.amazonaws.com", false, "bkt", true, "bkt.s3.us-east-1.amazonaws.com"},
		{"https://s3.us-east-1.amazonaws.com/", false, "with.dot", true, "s3.us-east-1.amazonaws.com"},
		{"https://acct.r2.cloudflarestorage.com", false, "bkt", true, "acct.r2.cloudflarestorage.com"},
		{"http://127.0.0.1:9000", true, "bkt", true, "127.0.0.1:9000"},
		{"http://127.0.0.1:9000", false, "bkt", false, ""},
		{"https://key:hunter2@example.com", false, "bkt", false, ""},
		{"https://example.com/path", false, "bkt", false, ""},
		{"https://example.com?x=1", false, "bkt", false, ""},
		{"ftp://example.com", false, "bkt", false, ""},
		{"example.com", false, "bkt", false, ""},
		{"https://example.com", false, "", false, ""},
		{"https://example.com", false, "a/b", false, ""},
		{"https://example.com", false, "Bkt", false, ""},
		{"https://example.com", false, "-bkt", false, ""},
		{"https://example.com", false, "bk", false, ""},
		{"https://example.com", false, "x@y.z", false, ""},
	} {
		c, err := New(Config{Endpoint: tc.endpoint, Region: "auto", Bucket: tc.bucket, Credentials: testCreds, AllowHTTP: tc.allowHTTP})
		if (err == nil) != tc.ok {
			t.Errorf("%s %q: %v", tc.endpoint, tc.bucket, err)
			continue
		}
		if err != nil {
			if strings.Contains(err.Error(), "hunter2") {
				t.Errorf("%s: the password in %q", tc.endpoint, err)
			}
			continue
		}
		if c.host != tc.host {
			t.Errorf("%s %q: host %s, want %s", tc.endpoint, tc.bucket, c.host, tc.host)
		}
	}
}

func fakeStore(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := New(Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", Credentials: testCreds, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// A redirect is not followed: the signed request never goes elsewhere.
func TestNoRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	})
	_, err := c.Get(context.Background(), "k", 0, -1)
	var e *Error
	if !errors.As(err, &e) || e.StatusCode != http.StatusTemporaryRedirect {
		t.Errorf("Get: %v, want a 307 error", err)
	}
	if elsewhere.Load() != 0 {
		t.Error("the redirect was followed")
	}
}

// A store that answers a ranged GET with the whole object fails the call.
func TestRangeIgnored(t *testing.T) {
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "bytes=2-4" {
			t.Errorf("Range %q", r.Header.Get("Range"))
		}
		io.WriteString(w, "0123456789")
	})
	if _, err := c.Get(context.Background(), "k", 2, 3); err == nil {
		t.Error("Get: no error")
	}
}

// What the store sends with an error beyond its code, message and request
// ID, such as the string it signed, is left out.
func TestErrorFields(t *testing.T) {
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>SignatureDoesNotMatch</Code>`+
			`<Message>The signature does not match.</Message><AWSAccessKeyId>AKID</AWSAccessKeyId>`+
			`<StringToSign>AWS4-HMAC-SHA256 secret-ish</StringToSign><RequestId>R1</RequestId></Error>`)
	})
	err := c.Delete(context.Background(), "k")
	want := "s3: DELETE k: 403 SignatureDoesNotMatch: The signature does not match. (request R1)"
	if err == nil || err.Error() != want {
		t.Errorf("Delete: %v\nwant %s", err, want)
	}
}

// CompleteMultipartUpload can answer 200 with an error in its body.
func TestCompleteErrorIn200(t *testing.T) {
	var aborted atomic.Int32
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch q := r.URL.Query(); {
		case q.Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
		case q.Has("partNumber"):
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"e"`)
		case r.Method == http.MethodPost:
			io.WriteString(w, `<Error><Code>InternalError</Code><Message>try again</Message></Error>`)
		case r.Method == http.MethodDelete && q.Get("uploadId") == "U1":
			aborted.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("%s %s", r.Method, r.URL)
		}
	})
	c.partSize = 4
	err := c.Put(context.Background(), "k", strings.NewReader("0123456789"), 10, PutOptions{})
	var e *Error
	if !errors.As(err, &e) || e.Code != "InternalError" {
		t.Errorf("Put: %v, want InternalError", err)
	}
	if aborted.Load() != 1 {
		t.Errorf("aborted %d times", aborted.Load())
	}
}

// A list that goes back or never ends is an error, also one whose pages
// repeat the last object with new tokens.
func TestListChecksPages(t *testing.T) {
	for name, pages := range map[string][]string{
		"out of order": {`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>p/b</Key></Contents></ListBucketResult>`,
			`<ListBucketResult><Contents><Key>p/a</Key></Contents></ListBucketResult>`},
		"same token": {`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>p/a</Key></Contents></ListBucketResult>`,
			`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>p/b</Key></Contents></ListBucketResult>`},
		"no token":     {`<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key></Contents></ListBucketResult>`},
		"other prefix": {`<ListBucketResult><Contents><Key>q/a</Key></Contents></ListBucketResult>`},
		"repeats on new tokens": {`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>p/a</Key></Contents></ListBucketResult>`,
			`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken><Contents><Key>p/a</Key></Contents></ListBucketResult>`,
			`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken><Contents><Key>p/a</Key></Contents></ListBucketResult>`},
		"same key, other object": {`<ListBucketResult><Contents><Key>p/a</Key><Size>1</Size><ETag>"x"</ETag></Contents><Contents><Key>p/a</Key><Size>2</Size><ETag>"y"</ETag></Contents></ListBucketResult>`},
	} {
		t.Run(name, func(t *testing.T) {
			n := 0
			c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
				if n == len(pages) {
					t.Fatal("asked for a page past the last")
				}
				io.WriteString(w, pages[n])
				n++
			})
			var err error
			for _, err = range c.List(context.Background(), "p/", "") {
				if err != nil {
					break
				}
			}
			if err == nil {
				t.Error("no error")
			}
		})
	}
}

// The body is signed by its hash: one that changes between the hash and the
// send is refused by the store.
func TestChangedBodyRefused(t *testing.T) {
	c, prefix := testStore(t)
	b := &flipper{data: []byte("0123456789")}
	err := c.Put(context.Background(), prefix+"k", b, 10, PutOptions{})
	if err == nil {
		t.Fatal("Put of a body that changed: no error")
	}
	if _, err := get(t, c, prefix+"k", 0, -1); !errors.Is(err, ErrNotFound) {
		t.Errorf("the object is there: %v", err)
	}
}

// flipper gives other bytes from its second read on.
type flipper struct {
	data  []byte
	reads atomic.Int32
}

func (f *flipper) ReadAt(p []byte, off int64) (int, error) {
	n, err := bytes.NewReader(f.data).ReadAt(p, off)
	if f.reads.Add(1) > 1 && n > 0 {
		p[0] ^= 1
	}
	return n, err
}

// No print of a client, or of a struct that holds one, shows a secret.
func TestClientPrintsNoSecret(t *testing.T) {
	c, err := New(Config{Endpoint: "https://example.com", Region: "auto", Bucket: "bkt",
		Credentials: Static(Credentials{AccessKeyID: "AKID", SecretAccessKey: "hunter2", SessionToken: "tok-42"})})
	if err != nil {
		t.Fatal(err)
	}
	type holder struct {
		c *Client
		v Client
		P *Client
	}
	h := holder{c, *c, c}
	for _, s := range []string{
		fmt.Sprintf("%v %+v %#v %s", c, c, c, c),
		fmt.Sprintf("%v %+v %#v", *c, *c, *c),
		fmt.Sprintf("%v %+v %#v", h, h, h),
		fmt.Sprintf("%v %+v %#v %d %x", c.creds, c.creds, c.creds, c.creds, c.creds),
	} {
		if strings.Contains(s, "hunter2") || strings.Contains(s, "tok-42") || strings.Contains(s, hexOf("hunter2")) {
			t.Errorf("a secret in %s", s)
		}
	}
}

func TestCheckKey(t *testing.T) {
	for key, ok := range map[string]bool{
		"ltx/0/0000000000000001-0000000000000001.ltx": true,
		"a b+c%d~é": true,
		"":          false,
		"/a":        false,
		"a/":        false,
		"a//b":      false,
		"./a":       false,
		"a/../b":    false,
		"\xff":      false,
	} {
		if err := checkKey(key); (err == nil) != ok {
			t.Errorf("checkKey(%q): %v", key, err)
		}
	}
}

// A range answer must hold all the bytes asked for, unless the object ends
// first.
func TestShortRange(t *testing.T) {
	for _, tc := range []struct {
		contentRange string
		body         string
		ok           bool
	}{
		{"bytes 0-9/100", "0123456789", true},
		{"bytes 0-4/5", "01234", true},    // the object ends
		{"bytes 0-4/100", "01234", false}, // cut short
		{"bytes 1-10/100", "0123456789", false},
		{"bytes 0-9/*", "0123456789", false},
	} {
		c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Range", tc.contentRange)
			w.WriteHeader(http.StatusPartialContent)
			io.WriteString(w, tc.body)
		})
		r, err := c.Get(context.Background(), "k", 0, 10)
		if err == nil {
			r.Close()
		}
		if (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.contentRange, err)
		}
	}
}

func TestRetryable(t *testing.T) {
	for status, want := range map[int]bool{500: true, 503: true, 429: true, 409: true, 412: false, 404: false, 403: false, 400: false} {
		if got := Retryable(&Error{StatusCode: status}); got != want {
			t.Errorf("Retryable(%d) = %v", status, got)
		}
	}
	// A connection closed with no answer.
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	})
	err := c.Put(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfNoneMatch: true})
	if !errors.Is(err, ErrNoAnswer) || !Retryable(err) || errors.Is(err, ErrPreconditionFailed) {
		t.Errorf("Put to a closed connection: %v", err)
	}
}

// A request that fails with an error that may pass is sent again, up to 3
// times in all, the same each time. Other errors are not, and the wait in
// between ends with ctx.
func TestRetries(t *testing.T) {
	var n, fails atomic.Int32
	var status atomic.Int32 // 0 closes the connection
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		if body, _ := io.ReadAll(r.Body); r.Method == http.MethodPut && string(body) != "x" {
			t.Errorf("body %q", body)
		}
		if fails.Add(-1) < 0 {
			w.WriteHeader(http.StatusOK)
			return
		}
		if status.Load() == 0 {
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.Close()
			}
			return
		}
		w.WriteHeader(int(status.Load()))
	})
	c.retryWait = time.Millisecond
	put := func() error {
		return c.Put(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfNoneMatch: true})
	}
	for _, tc := range []struct {
		status, fails, sent int32
		ok                  bool
	}{
		{503, 2, 3, true}, {500, 1, 2, true}, {429, 2, 3, true}, {0, 2, 3, true},
		{503, 3, 3, false}, {0, 5, 3, false},
		{400, 1, 1, false}, {403, 1, 1, false}, {412, 1, 1, false},
	} {
		n.Store(0)
		status.Store(tc.status)
		fails.Store(tc.fails)
		err := put()
		if (err == nil) != tc.ok || n.Load() != tc.sent {
			t.Errorf("%d answered %d times: %d sent, %v", tc.status, tc.fails, n.Load(), err)
		}
		var e *Error
		if !tc.ok && tc.status != 0 && (!errors.As(err, &e) || e.StatusCode != int(tc.status)) {
			t.Errorf("%d answered %d times: %v", tc.status, tc.fails, err)
		}
	}
	// The wait ends with ctx.
	c.retryWait = time.Hour
	status.Store(503)
	fails.Store(5)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	// The error says both.
	var e *Error
	if err := c.Delete(ctx, "k"); !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &e) || time.Since(start) > 10*time.Second {
		t.Errorf("Delete with ctx done in the wait: %v after %v", err, time.Since(start))
	}
}

// A multipart upload whose context ends is aborted all the same.
func TestAbortOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var aborted atomic.Int32
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch q := r.URL.Query(); {
		case q.Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
		case q.Has("partNumber"):
			io.Copy(io.Discard, r.Body)
			cancel()
			<-r.Context().Done()
		case r.Method == http.MethodDelete && q.Get("uploadId") == "U1":
			aborted.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("%s %s", r.Method, r.URL)
		}
	})
	c.partSize = 4
	err := c.Put(ctx, "k", strings.NewReader("0123456789"), 10, PutOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Put: %v, want context.Canceled", err)
	}
	if aborted.Load() != 1 {
		t.Errorf("aborted %d times", aborted.Load())
	}
}

// Leaving a list early asks for no more pages.
func TestListStops(t *testing.T) {
	var pages atomic.Int32
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		pages.Add(1)
		io.WriteString(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t`+
			r.URL.Query().Get("continuation-token")+`x</NextContinuationToken><Contents><Key>p/`+
			r.URL.Query().Get("continuation-token")+`a</Key></Contents><Contents><Key>p/`+
			r.URL.Query().Get("continuation-token")+`b</Key></Contents></ListBucketResult>`)
	})
	n := 0
	for _, err := range c.List(context.Background(), "p/", "") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 3 {
			break
		}
	}
	if pages.Load() != 2 {
		t.Errorf("%d pages asked for, want 2", pages.Load())
	}
}

// A store that puts the session token of the request in its error message:
// the error the client gives does not have it.
func TestErrorScrubsToken(t *testing.T) {
	const token = "session-token-0123456789"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		echo := `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidToken</Code><Message>bad token ` +
			req.Header.Get("X-Amz-Security-Token") + `</Message></Error>`
		switch {
		case req.Method == http.MethodPost && req.URL.Query().Has("uploads"):
			fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
		case req.Method == http.MethodPut && req.URL.Query().Has("partNumber"):
			w.Header().Set("ETag", `"e"`)
		case req.Method == http.MethodPost:
			fmt.Fprint(w, echo) // 200 with an error
		case req.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, echo)
		}
	}))
	defer srv.Close()
	creds := Static(Credentials{AccessKeyID: "AKID", SecretAccessKey: "SECRET", SessionToken: token})
	c, err := New(Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", Credentials: creds, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("data")
	for _, multipart := range []bool{false, true} {
		err := c.Put(context.Background(), "k", bytes.NewReader(body), int64(len(body)), PutOptions{Multipart: multipart})
		if err == nil || !strings.Contains(err.Error(), "bad token") {
			t.Fatalf("multipart %t: %v", multipart, err)
		}
		if strings.Contains(err.Error(), token) {
			t.Fatalf("multipart %t: the error has the token: %v", multipart, err)
		}
	}
}

type rotating struct{ n atomic.Int64 }

func (r *rotating) Credentials(context.Context) (Credentials, error) {
	n := r.n.Add(1)
	return Credentials{AccessKeyID: "AKID", SecretAccessKey: fmt.Sprintf("SECRET-%d", n), SessionToken: fmt.Sprintf("session-token-%d", n)}, nil
}

// The credentials change while a request waits for its answer: its error
// still has the token it was signed with taken out.
func TestErrorScrubsRotatedToken(t *testing.T) {
	var c *Client
	var first atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		if first.CompareAndSwap(false, true) {
			c.Head(req.Context(), "other") // signed with the next credentials
		}
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>InvalidToken</Code><Message>bad token `+
			req.Header.Get("X-Amz-Security-Token")+`</Message></Error>`)
	}))
	defer srv.Close()
	var err error
	c, err = New(Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", Credentials: &rotating{}, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("data")
	err = c.Put(context.Background(), "k", bytes.NewReader(body), int64(len(body)), PutOptions{})
	if err == nil || !strings.Contains(err.Error(), "bad token") {
		t.Fatal(err)
	}
	if strings.Contains(err.Error(), "session-token-") {
		t.Fatalf("the error has the token: %v", err)
	}
}

// A store may copy the token into any part of its answer: no error has it,
// in what it prints or in the fields of an *Error.
func TestErrorScrubsEveryField(t *testing.T) {
	const token = "session+token/0123456789=" // escaped in a URL
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		io.Copy(io.Discard, req.Body)
		tok := req.Header.Get("X-Amz-Security-Token")
		switch {
		case req.URL.Path == "/bkt/fields":
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, `<Error><Code>Bad%s</Code><Message>m %s</Message><RequestId>r%s</RequestId></Error>`, tok, tok, tok)
		case req.URL.Path == "/bkt/header":
			w.Header().Set("X-Amz-Request-Id", "r"+tok)
			w.WriteHeader(http.StatusForbidden)
		case req.URL.Path == "/bkt/range":
			w.Header().Set("Content-Range", "bytes 0-1/"+tok)
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, "ab")
		case req.URL.Query().Has("list-type"):
			fmt.Fprintf(w, `<ListBucketResult><Contents><Key>k</Key><Size>%s</Size></Contents></ListBucketResult>`, tok)
		case req.Method == http.MethodPost && req.URL.Query().Has("uploads"):
			fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>u%s</UploadId></InitiateMultipartUploadResult>`, tok)
		case req.URL.Path == "/bkt/drop" && req.URL.Query().Has("partNumber"):
			// No answer: the error of the transport has the URL.
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				conn.Close()
			}
		default: // the part and the abort of the upload
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer srv.Close()
	creds := Static(Credentials{AccessKeyID: "AKID", SecretAccessKey: "SECRET", SessionToken: token})
	c, err := New(Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", Credentials: creds, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	check := func(what string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: no error", what)
		}
		for _, tok := range []string{token, url.QueryEscape(token), url.PathEscape(token)} {
			if strings.Contains(err.Error(), tok) {
				t.Errorf("%s: the error has the token: %v", what, err)
			}
		}
		var e *Error
		if errors.As(err, &e) && strings.Contains(fmt.Sprintf("%+v", *e), token) {
			t.Errorf("%s: a field of the error has the token: %+v", what, *e)
		}
	}
	_, err = c.Get(ctx, "fields", 0, -1)
	check("fields", err)
	_, err = c.Get(ctx, "header", 0, -1)
	check("header", err)
	_, err = c.Get(ctx, "range", 0, 2)
	check("range", err)
	body := []byte("data")
	check("upload", c.Put(ctx, "upload", bytes.NewReader(body), int64(len(body)), PutOptions{Multipart: true}))
	check("drop", c.Put(ctx, "drop", bytes.NewReader(body), int64(len(body)), PutOptions{Multipart: true}))
	for _, err := range c.List(ctx, "", "") {
		check("list", err)
		break
	}
}

// A store that stops sending or reading in the middle of a request: the
// request ends once nothing moved for c.idle.
func TestStalled(t *testing.T) {
	release := make(chan struct{})
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		n.Add(1)
		switch req.URL.Path {
		case "/bkt/get", "/bkt/error":
			if req.URL.Path == "/bkt/error" {
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				w.Header().Set("Content-Length", "100")
			}
			w.Write([]byte("<"))
			w.(http.Flusher).Flush()
		}
		// put: the body is never read.
		select {
		case <-release:
		case <-req.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	creds := Static(Credentials{AccessKeyID: "AKID", SecretAccessKey: "SECRET"})
	c, err := New(Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "bkt", Credentials: creds, AllowHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	c.idle = 100 * time.Millisecond
	ctx := context.Background()
	bounded := func(what string, f func() error) {
		t.Helper()
		n.Store(0)
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			if err == nil {
				t.Errorf("%s: no error", what)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: still waiting", what)
		}
		// It waited already: it is not sent again.
		if n.Load() != 1 {
			t.Errorf("%s: sent %d times", what, n.Load())
		}
	}
	bounded("get", func() error {
		body, err := c.Get(ctx, "get", 0, -1)
		if err != nil {
			return err
		}
		defer body.Close()
		_, err = io.ReadAll(body)
		return err
	})
	bounded("error", func() error {
		_, err := c.Get(ctx, "error", 0, -1)
		return err
	})
	big := make([]byte, 64<<20)
	bounded("put", func() error {
		return c.Put(ctx, "put", bytes.NewReader(big), int64(len(big)), PutOptions{})
	})
}

// A key listed twice in a row, the same object both times, is listed once:
// MinIO does that while objects are written.
func TestListRepeatedKey(t *testing.T) {
	pages := []string{
		`<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t1</NextContinuationToken>` +
			`<Contents><Key>p/a</Key><Size>1</Size><ETag>"x"</ETag></Contents>` +
			`<Contents><Key>p/b</Key><Size>2</Size><ETag>"y"</ETag></Contents>` +
			`<Contents><Key>p/b</Key><Size>2</Size><ETag>"y"</ETag></Contents></ListBucketResult>`,
		`<ListBucketResult><Contents><Key>p/b</Key><Size>2</Size><ETag>"y"</ETag></Contents>` +
			`<Contents><Key>p/c</Key><Size>3</Size><ETag>"z"</ETag></Contents></ListBucketResult>`,
	}
	n := 0
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, pages[n])
		n++
	})
	var keys []string
	for o, err := range c.List(context.Background(), "p/", "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, o.Key)
	}
	if got := strings.Join(keys, " "); got != "p/a p/b p/c" {
		t.Fatalf("listed %s, want p/a p/b p/c", got)
	}
}

// PutObject sends If-Match as given and gives the ETag the store answered,
// for one PUT and for a multipart upload. If-Match goes with one PUT only.
func TestPutObjectIfMatch(t *testing.T) {
	var ifMatch atomic.Value
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch q := r.URL.Query(); {
		case q.Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
		case q.Has("partNumber"):
			io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"p"`)
		case r.Method == http.MethodPost:
			io.Copy(io.Discard, r.Body)
			io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"m-1"</ETag></CompleteMultipartUploadResult>`)
		case r.Method == http.MethodPut:
			io.Copy(io.Discard, r.Body)
			ifMatch.Store(r.Header.Get("If-Match"))
			w.Header().Set("ETag", `"e2"`)
		default:
			t.Errorf("%s %s", r.Method, r.URL)
		}
	})
	etag, err := c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfMatch: new(`"e1"`)})
	if err != nil || etag != `"e2"` || ifMatch.Load() != `"e1"` {
		t.Errorf("PutObject: ETag %s, If-Match sent %v, %v", etag, ifMatch.Load(), err)
	}
	etag, err = c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{Multipart: true})
	if err != nil || etag != `"m-1"` {
		t.Errorf("multipart PutObject: ETag %s, %v", etag, err)
	}
	if _, err := c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfMatch: new(`"e1"`), Multipart: true}); err == nil {
		t.Error("If-Match with a multipart upload: no error")
	}
	if _, err := c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfMatch: new(`"e1"`), IfNoneMatch: true}); err == nil {
		t.Error("If-Match with If-None-Match: no error")
	}
}

// A request with Once goes one time, whatever the answer.
func TestOnce(t *testing.T) {
	var n atomic.Int32
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c.retryWait = time.Millisecond
	_, err := c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfMatch: new(`"e"`), Once: true})
	if !Retryable(err) || n.Load() != 1 {
		t.Errorf("PutObject with Once: sent %d times, %v", n.Load(), err)
	}
	n.Store(0)
	if _, err := c.HeadOnce(context.Background(), "k"); !Retryable(err) || n.Load() != 1 {
		t.Errorf("HeadOnce: sent %d times, %v", n.Load(), err)
	}
	n.Store(0)
	if _, err := c.Head(context.Background(), "k"); !Retryable(err) || n.Load() != tries {
		t.Errorf("Head: sent %d times, %v", n.Load(), err)
	}
}

// With Once, the request that writes the object goes one time: the PUT,
// or the completion of a multipart upload. The steps before the completion
// write nothing, and go again: a part that fails is sent again alone. An
// error before the request that writes is ErrNotSent, and one of it is
// not.
func TestOnceWritesOnce(t *testing.T) {
	ctx := context.Background()
	data := []byte("0123456789")
	sum := sha256.Sum256(data)
	opt := PutOptions{IfNoneMatch: true, Once: true, SHA256: &sum}
	rc := &recorder{failN: map[string]int{"create": 1, "part": 1}}
	c := rc.client(t)
	c.partSize = 4
	c.retryWait = time.Millisecond
	if _, err := c.PutObject(ctx, "k", bytes.NewReader(data), 10, opt); err != nil {
		t.Fatal(err)
	}
	want := []string{"create", "create",
		"part 1 " + hexSum(data[0:4]) + " 0123", "part 1 " + hexSum(data[0:4]) + " 0123",
		"part 2 " + hexSum(data[4:8]) + " 4567", "part 3 " + hexSum(data[8:]) + " 89", "complete"}
	if got := rc.take(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	steps := func(got []string, step string) int {
		n := 0
		for _, s := range got {
			if strings.Fields(s)[0] == step {
				n++
			}
		}
		return n
	}
	rc.fail = map[string]int{"complete": http.StatusServiceUnavailable}
	_, err := c.PutObject(ctx, "k", bytes.NewReader(data), 10, opt)
	if got := rc.take(); !Retryable(err) || errors.Is(err, ErrNotSent) || steps(got, "complete") != 1 {
		t.Errorf("a completion that fails: sent %q, %v", got, err)
	}
	rc.fail = map[string]int{"part": http.StatusServiceUnavailable}
	_, err = c.PutObject(ctx, "k", bytes.NewReader(data), 10, opt)
	if got := rc.take(); !errors.Is(err, ErrNotSent) || steps(got, "part") != tries || steps(got, "complete") != 0 {
		t.Errorf("a part that fails: sent %q, %v", got, err)
	}
	rc.fail = nil
	_, err = c.PutObject(ctx, "k", bytes.NewReader([]byte("0123456788")), 10, opt)
	if !errors.Is(err, ErrBodyChanged) || !errors.Is(err, ErrNotSent) {
		t.Errorf("changed bytes: %v, want ErrBodyChanged and ErrNotSent", err)
	}
	rc.take()
	c.partSize = 64 << 20
	rc.fail = map[string]int{"put": http.StatusServiceUnavailable}
	_, err = c.PutObject(ctx, "k", bytes.NewReader(data), 10, opt)
	if got := rc.take(); !Retryable(err) || errors.Is(err, ErrNotSent) || len(got) != 1 {
		t.Errorf("one PUT that fails: sent %q, %v", got, err)
	}
}

// GetObject reads the whole object and its ETag, and refuses one larger
// than its limit.
func TestGetObject(t *testing.T) {
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			t.Errorf("Range %q", r.Header.Get("Range"))
		}
		w.Header().Set("ETag", `"e"`)
		io.WriteString(w, "0123456789")
	})
	b, etag, err := c.GetObject(context.Background(), "k", 10)
	if err != nil || string(b) != "0123456789" || etag != `"e"` {
		t.Errorf("GetObject: %q %s %v", b, etag, err)
	}
	if _, _, err := c.GetObject(context.Background(), "k", 9); err == nil {
		t.Error("GetObject of an object past its limit: no error")
	}
}

// An If-Match with an empty ETag is refused, and nothing is sent: a PUT
// without its condition would write over any object.
func TestPutObjectEmptyIfMatch(t *testing.T) {
	var n atomic.Int32
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"e2"`)
	})
	if _, err := c.PutObject(context.Background(), "k", strings.NewReader("x"), 1, PutOptions{IfMatch: new("")}); err == nil || n.Load() != 0 {
		t.Errorf("If-Match with no ETag: sent %d times, %v", n.Load(), err)
	}
}

// summed is a body that knows the SHA-256 of some of its ranges, and
// counts the bytes read from it.
type summed struct {
	data []byte
	sums map[[2]int64][32]byte
	read atomic.Int64
}

func (s *summed) ReadAt(p []byte, off int64) (int, error) {
	n, err := bytes.NewReader(s.data).ReadAt(p, off)
	s.read.Add(int64(n))
	return n, err
}

func (s *summed) SHA256(off, n int64) ([32]byte, bool) {
	sum, ok := s.sums[[2]int64{off, n}]
	return sum, ok
}

// A body that knows the SHA-256 of a request's bytes is read once, to
// send it, and the request is signed with that SHA-256. One that does not
// is read to hash it first.
func TestSummedBody(t *testing.T) {
	var mu sync.Mutex
	var hashes []string
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		switch q := r.URL.Query(); {
		case q.Has("uploads"):
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
			return
		case r.Method == http.MethodPost:
			io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"e"</ETag></CompleteMultipartUploadResult>`)
			return
		}
		mu.Lock()
		hashes = append(hashes, r.Header.Get("X-Amz-Content-Sha256"))
		mu.Unlock()
		w.Header().Set("ETag", `"e"`)
	})
	data := []byte("0123456789")
	sum := func(off, n int64) [32]byte { return sha256.Sum256(data[off : off+n]) }
	for _, tc := range []struct {
		name     string
		partSize int64
		ranges   [][2]int64
		read     int64
	}{
		{"one PUT", 64 << 20, [][2]int64{{0, 10}}, 10},
		{"parts", 4, [][2]int64{{0, 4}, {4, 4}, {8, 2}}, 10},
		{"other ranges", 4, [][2]int64{{0, 10}}, 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hashes = nil
			c.partSize = tc.partSize
			b := &summed{data: data, sums: map[[2]int64][32]byte{}}
			for _, r := range tc.ranges {
				// Wrong on purpose: the client must take it as it is.
				s := sum(r[0], r[1])
				s[0] ^= 1
				b.sums[r] = s
			}
			if err := c.Put(context.Background(), "k", b, 10, PutOptions{}); err != nil {
				t.Fatal(err)
			}
			if n := b.read.Load(); n != tc.read {
				t.Errorf("%d bytes read, want %d", n, tc.read)
			}
			var want []string
			for off := int64(0); off < 10; off += tc.partSize {
				n := min(tc.partSize, 10-off)
				s, ok := b.sums[[2]int64{off, n}]
				if !ok {
					s = sum(off, n)
				}
				want = append(want, hex.EncodeToString(s[:]))
			}
			if fmt.Sprint(hashes) != fmt.Sprint(want) {
				t.Errorf("signed with %v, want %v", hashes, want)
			}
		})
	}
}

// GetObjectIfNoneMatch sends the ETag it is given as If-None-Match: a 304
// says the object is unchanged, with no body, and a 200 gives the object
// and its ETag. An empty ETag is refused and nothing is sent, and a 304
// that names another ETag is an error.
func TestGetObjectIfNoneMatch(t *testing.T) {
	var sent atomic.Int32
	etag304 := `"e1"`
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		sent.Add(1)
		if r.Method != http.MethodGet || r.Header.Get("Range") != "" {
			t.Errorf("%s with Range %q", r.Method, r.Header.Get("Range"))
		}
		if !strings.Contains(r.Header.Get("Authorization"), "if-none-match") {
			t.Errorf("If-None-Match not signed: %q", r.Header.Get("Authorization"))
		}
		if r.Header.Get("If-None-Match") == `"e1"` {
			w.Header().Set("ETag", etag304)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"e2"`)
		io.WriteString(w, "0123456789")
	})
	ctx := context.Background()
	b, etag, modified, err := c.GetObjectIfNoneMatch(ctx, "k", `"e1"`, 10)
	if err != nil || modified || b != nil || etag != `"e1"` {
		t.Errorf("unchanged: %q %s modified %v, %v", b, etag, modified, err)
	}
	b, etag, modified, err = c.GetObjectIfNoneMatch(ctx, "k", `"e0"`, 10)
	if err != nil || !modified || string(b) != "0123456789" || etag != `"e2"` {
		t.Errorf("changed: %q %s modified %v, %v", b, etag, modified, err)
	}
	if _, _, _, err := c.GetObjectIfNoneMatch(ctx, "k", `"e0"`, 9); err == nil {
		t.Error("an object past its limit: no error")
	}
	etag304 = `"e9"`
	if _, _, _, err := c.GetObjectIfNoneMatch(ctx, "k", `"e1"`, 10); err == nil {
		t.Error("a 304 of another ETag: no error")
	}
	n := sent.Load()
	if _, _, _, err := c.GetObjectIfNoneMatch(ctx, "k", "", 10); err == nil || sent.Load() != n {
		t.Errorf("an empty ETag: %v, %d requests sent", err, sent.Load()-n)
	}
}

// recorder is a fake store that answers every request of a PUT or a
// multipart upload, and writes down each one: its step, and for a body
// the SHA-256 it was signed with and the bytes it carried.
type recorder struct {
	mu    sync.Mutex
	steps []string
	fail  map[string]int // a status to answer to a step
	// failN is how many of the next requests of a step get 503.
	failN map[string]int
}

func (rc *recorder) client(t *testing.T) *Client {
	return fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := r.URL.Query()
		var step string
		switch {
		case q.Has("uploads"):
			step = "create"
		case q.Has("partNumber"):
			step = fmt.Sprintf("part %s %s %s", q.Get("partNumber"), r.Header.Get("X-Amz-Content-Sha256"), body)
		case r.Method == http.MethodPost:
			step = "complete"
		case r.Method == http.MethodDelete:
			step = "abort"
		default:
			step = fmt.Sprintf("put %s %s", r.Header.Get("X-Amz-Content-Sha256"), body)
		}
		rc.mu.Lock()
		rc.steps = append(rc.steps, step)
		status := rc.fail[strings.Fields(step)[0]]
		if rc.failN[strings.Fields(step)[0]] > 0 {
			rc.failN[strings.Fields(step)[0]]--
			status = http.StatusServiceUnavailable
		}
		rc.mu.Unlock()
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		switch strings.Fields(step)[0] {
		case "create":
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
		case "complete":
			io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"e"</ETag></CompleteMultipartUploadResult>`)
		case "abort":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("ETag", `"e"`)
		}
	})
}

func (rc *recorder) take() []string {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	s := rc.steps
	rc.steps = nil
	return s
}

func hexSum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// PutBytes sends the bytes it is given in one PUT, signed with the
// SHA-256 the caller gives, which it does not compute again: a store
// that checks it refuses bytes that are not those. It needs the SHA-256,
// and takes no more than a part. Each try sends the same bytes.
func TestPutBytes(t *testing.T) {
	rc := &recorder{}
	c := rc.client(t)
	c.retryWait = time.Millisecond
	ctx := context.Background()
	b := []byte("0123456789")
	sum := sha256.Sum256(b)
	if _, err := c.PutBytes(ctx, "k", b, PutOptions{SHA256: &sum}); err != nil {
		t.Fatal(err)
	}
	if got, want := rc.take(), []string{"put " + hexSum(b) + " 0123456789"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	// Taken as it is given.
	other := sha256.Sum256([]byte("other"))
	if _, err := c.PutBytes(ctx, "k", b, PutOptions{SHA256: &other}); err != nil {
		t.Fatal(err)
	}
	if got, want := rc.take(), []string{"put " + hexSum([]byte("other")) + " 0123456789"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	// Sent again after a 503, the same bytes.
	rc.fail = map[string]int{"put": http.StatusServiceUnavailable}
	if _, err := c.PutBytes(ctx, "k", b, PutOptions{SHA256: &sum}); err == nil {
		t.Fatal("PutBytes after 503s: no error")
	}
	for _, s := range rc.take() {
		if s != "put "+hexSum(b)+" 0123456789" {
			t.Errorf("sent again: %q", s)
		}
	}
	rc.fail = nil
	for _, tc := range []struct {
		name     string
		partSize int64
		opt      PutOptions
	}{
		{"no SHA-256", 64 << 20, PutOptions{}},
		{"multipart", 64 << 20, PutOptions{SHA256: &sum, Multipart: true}},
		{"larger than a part", 4, PutOptions{SHA256: &sum}},
	} {
		c.partSize = tc.partSize
		if _, err := c.PutBytes(ctx, "k", b, tc.opt); err == nil {
			t.Errorf("%s: no error", tc.name)
		}
		if s := rc.take(); len(s) > 0 {
			t.Errorf("%s: sent %q", tc.name, s)
		}
	}
}

// With the SHA-256 of the whole object given, a multipart upload hashes
// each part from the bytes it reads, never from a Summed body, adds them
// to the SHA-256 of the whole, and aborts before the completion when it
// is not the one given. One PUT is not sent when the bytes it read are
// not of it.
func TestPutChecksWhole(t *testing.T) {
	rc := &recorder{}
	c := rc.client(t)
	c.partSize = 4
	ctx := context.Background()
	data := []byte("0123456789")
	right := sha256.Sum256(data)
	wrong := right
	wrong[0] ^= 1
	parts := []string{
		"part 1 " + hexSum(data[0:4]) + " 0123",
		"part 2 " + hexSum(data[4:8]) + " 4567",
		"part 3 " + hexSum(data[8:]) + " 89",
	}
	// A Summed body whose sums are wrong: not used.
	body := &summed{data: data, sums: map[[2]int64][32]byte{{0, 4}: wrong, {4, 4}: wrong, {8, 2}: wrong}}
	if _, err := c.PutObject(ctx, "k", body, 10, PutOptions{SHA256: &right}); err != nil {
		t.Fatal(err)
	}
	if got, want := rc.take(), append(append([]string{"create"}, parts...), "complete"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	_, err := c.PutObject(ctx, "k", bytes.NewReader(data), 10, PutOptions{SHA256: &wrong})
	if !errors.Is(err, ErrBodyChanged) {
		t.Errorf("a wrong SHA-256 of the whole: %v, want ErrBodyChanged", err)
	}
	if got, want := rc.take(), append(append([]string{"create"}, parts...), "abort"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	// Bytes that changed after the caller hashed them.
	_, err = c.PutObject(ctx, "k", bytes.NewReader([]byte("0123456788")), 10, PutOptions{SHA256: &right})
	if !errors.Is(err, ErrBodyChanged) {
		t.Errorf("changed bytes: %v, want ErrBodyChanged", err)
	}
	if got := rc.take(); len(got) == 0 || got[len(got)-1] != "abort" || slices.Contains(got, "complete") {
		t.Errorf("sent %q", got)
	}
	// One PUT.
	c.partSize = 64 << 20
	if _, err := c.PutObject(ctx, "k", bytes.NewReader(data), 10, PutOptions{SHA256: &right}); err != nil {
		t.Fatal(err)
	}
	if got, want := rc.take(), []string{"put " + hexSum(data) + " 0123456789"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent %q, want %q", got, want)
	}
	_, err = c.PutObject(ctx, "k", &summed{data: data, sums: map[[2]int64][32]byte{{0, 10}: wrong}}, 10, PutOptions{SHA256: &wrong})
	if !errors.Is(err, ErrBodyChanged) {
		t.Errorf("one PUT of a wrong SHA-256: %v, want ErrBodyChanged", err)
	}
	if got := rc.take(); len(got) > 0 {
		t.Errorf("sent %q", got)
	}
}

// The steps of a multipart upload, one call each, each sent once: a part
// signed with the SHA-256 the caller gives, a completion that names the
// parts given and takes If-None-Match, and an abort.
func TestMultipartSteps(t *testing.T) {
	var mu sync.Mutex
	var steps []string
	status := 0
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		q := r.URL.Query()
		mu.Lock()
		defer mu.Unlock()
		var step string
		switch {
		case q.Has("uploads"):
			step = "create " + r.Header.Get("X-Amz-Meta-Sha256")
		case q.Has("partNumber"):
			step = fmt.Sprintf("part %s %s %s %s", q.Get("uploadId"), q.Get("partNumber"), r.Header.Get("X-Amz-Content-Sha256"), body)
		case r.Method == http.MethodPost:
			step = fmt.Sprintf("complete %s %q %s", q.Get("uploadId"), r.Header.Get("If-None-Match"), body)
		case r.Method == http.MethodDelete:
			step = "abort " + q.Get("uploadId")
		}
		steps = append(steps, step)
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		switch strings.Fields(step)[0] {
		case "create":
			io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>U1</UploadId></InitiateMultipartUploadResult>`)
		case "part":
			w.Header().Set("ETag", `"p`+q.Get("partNumber")+`"`)
		case "complete":
			io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"e-2"</ETag></CompleteMultipartUploadResult>`)
		case "abort":
			w.WriteHeader(http.StatusNoContent)
		}
	})
	take := func() []string {
		mu.Lock()
		defer mu.Unlock()
		s := steps
		steps = nil
		return s
	}
	ctx := context.Background()
	id, err := c.CreateMultipartUpload(ctx, "k", PutOptions{Metadata: map[string]string{"sha256": "ab"}})
	if err != nil || id != "U1" {
		t.Fatalf("CreateMultipartUpload: %q, %v", id, err)
	}
	wrong := sha256.Sum256([]byte("other"))
	e1, err := c.UploadPart(ctx, "k", id, 1, []byte("0123"), wrong)
	if err != nil || e1 != `"p1"` {
		t.Fatalf("UploadPart: %q, %v", e1, err)
	}
	etag, err := c.CompleteMultipartUpload(ctx, "k", id, []Part{{1, e1}}, true)
	if err != nil || etag != `"e-2"` {
		t.Fatalf("CompleteMultipartUpload: %q, %v", etag, err)
	}
	if err := c.AbortMultipartUpload(ctx, "k", id); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"create ab",
		"part U1 1 " + hexSum([]byte("other")) + " 0123",
		`complete U1 "*" <CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>&#34;p1&#34;</ETag></Part></CompleteMultipartUpload>`,
		"abort U1",
	}
	if got := take(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("sent\n%q\nwant\n%q", got, want)
	}
	if _, err := c.CompleteMultipartUpload(ctx, "k", id, []Part{{1, e1}}, false); err != nil {
		t.Fatal(err)
	}
	if got := take(); len(got) != 1 || !strings.HasPrefix(got[0], `complete U1 "" `) {
		t.Errorf("sent %q", got)
	}

	// Each sent once.
	mu.Lock()
	status = http.StatusServiceUnavailable
	mu.Unlock()
	for name, call := range map[string]func() error{
		"create":   func() error { _, err := c.CreateMultipartUpload(ctx, "k", PutOptions{}); return err },
		"part":     func() error { _, err := c.UploadPart(ctx, "k", id, 1, []byte("0123"), wrong); return err },
		"complete": func() error { _, err := c.CompleteMultipartUpload(ctx, "k", id, []Part{{1, e1}}, true); return err },
		"abort":    func() error { return c.AbortMultipartUpload(ctx, "k", id) },
	} {
		if err := call(); statusOf(err) != http.StatusServiceUnavailable {
			t.Errorf("%s: %v, want 503", name, err)
		}
		if got := take(); len(got) != 1 {
			t.Errorf("%s: sent %d times", name, len(got))
		}
	}
}

func statusOf(err error) int {
	var e *Error
	if errors.As(err, &e) {
		return e.StatusCode
	}
	return 0
}

// GetRange gives the bytes of the range, the length of the object from
// Content-Range, its ETag and metadata. An answer that is not the range
// asked for fails the call.
func TestGetRange(t *testing.T) {
	for _, tc := range []struct {
		status       int
		contentRange string
		body         string
		ok           bool
	}{
		{206, "bytes 2-4/100", "234", true},
		{206, "bytes 2-3/4", "23", true},     // the object ends
		{206, "bytes 2-3/100", "23", false},  // cut short
		{206, "bytes 2-4/100", "23", false},  // fewer bytes than it says
		{206, "bytes 3-5/100", "345", false}, // another range
		{206, "bytes 2-4/*", "234", false},   // no length
		{200, "", "0123456789", false},       // the range ignored
	} {
		c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.Header.Get("Range") != "bytes=2-4" {
				t.Errorf("%s with Range %q", r.Method, r.Header.Get("Range"))
			}
			w.Header().Set("ETag", `"e1"`)
			w.Header().Set("X-Amz-Meta-Sha256", "abc")
			if tc.contentRange != "" {
				w.Header().Set("Content-Range", tc.contentRange)
			}
			w.WriteHeader(tc.status)
			io.WriteString(w, tc.body)
		})
		got, err := c.GetRange(context.Background(), "k", 2, 3)
		if (err == nil) != tc.ok {
			t.Errorf("%d %q %q: %v", tc.status, tc.contentRange, tc.body, err)
			continue
		}
		if err != nil {
			continue
		}
		_, _, total, _ := contentRange(tc.contentRange)
		if string(got.Body) != tc.body || got.Size != total || got.ETag != `"e1"` || got.Metadata["sha256"] != "abc" {
			t.Errorf("%q: %+v", tc.contentRange, got)
		}
	}
	c := fakeStore(t, func(w http.ResponseWriter, r *http.Request) { t.Error("sent") })
	for _, r := range [][2]int64{{-1, 3}, {0, 0}, {0, -1}} {
		if _, err := c.GetRange(context.Background(), "k", r[0], r[1]); err == nil {
			t.Errorf("GetRange of %d bytes from %d: no error", r[1], r[0])
		}
	}
}
