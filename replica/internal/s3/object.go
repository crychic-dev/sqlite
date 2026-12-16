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
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"iter"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// PutOptions are the options of Put.
type PutOptions struct {
	// IfNoneMatch writes the object only if the key has none: Put fails
	// with ErrPreconditionFailed when it has.
	IfNoneMatch bool
	// IfMatch, when not nil, writes the object only if the key holds an
	// object of this ETag, given as the store gives it (with its quotes):
	// Put fails with ErrPreconditionFailed when it holds another, and with a
	// 404 (AWS) or a 412 when it holds none. Only one PUT takes it, not a
	// multipart upload, and not with IfNoneMatch. An empty ETag is refused,
	// and nothing is sent: a write without its condition could write over
	// any object.
	IfMatch *string
	// Once sends the request that writes the object one time, never again
	// after an error: the PUT, or the completion of a multipart upload. The
	// replicator finds out what became of such a write by reading the key,
	// and sends it again itself. The steps of a multipart upload before its
	// completion write nothing, and go again as any request: a part that
	// fails is sent again alone.
	Once bool
	// Multipart sends the object as a multipart upload even when it fits
	// one PUT, as one part: a probe of whether the store makes the
	// completion of an upload conditional too.
	Multipart bool
	// Metadata is stored with the object as x-amz-meta-<name>. Names are
	// lower case letters, digits and '-', values printable ASCII.
	Metadata map[string]string
	// SHA256, when not nil, is the SHA-256 of the whole object, as the
	// caller computed it of the bytes it checked. PutObject hashes the
	// bytes it reads, never with the sums of a Summed body, and fails with
	// ErrBodyChanged before the request that makes the object when they are
	// not of it: one PUT is not sent, and a multipart upload is aborted
	// before its completion. The store refuses a part whose bytes changed
	// between their hash and their send (they are read twice). PutBytes
	// takes it as the SHA-256 of its bytes, and needs it.
	SHA256 *[sha256.Size]byte
}

// ErrBodyChanged: the bytes read of a body are not those of the SHA-256
// the caller gave (PutOptions.SHA256). They changed since the caller
// checked them. Nothing was made at the key.
var ErrBodyChanged = errors.New("s3: the body is not the bytes of its SHA-256")

// ErrNotSent is an error of a write found before the request that writes
// the object was sent: the PUT, or the completion of a multipart upload.
// The write made nothing at the key. Put marks its errors with it (any
// ErrBodyChanged is one), and its text is the error's own.
var ErrNotSent = errors.New("s3: the write of the object was not sent")

// NotSent marks err as found before the request that writes the object was
// sent (ErrNotSent), with the text of err: for a store in memory that does
// as the client does.
func NotSent(err error) error {
	if err == nil {
		return nil
	}
	return notSent{err}
}

type notSent struct{ error }

func (e notSent) Unwrap() error        { return e.error }
func (e notSent) Is(target error) bool { return target == ErrNotSent }

func (o PutOptions) header() (http.Header, error) {
	h := http.Header{}
	for name, v := range o.Metadata {
		if name == "" || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789-") != "" {
			return nil, fmt.Errorf("s3: %q is not a metadata name", name)
		}
		for i := 0; i < len(v); i++ {
			if v[i] < ' ' || v[i] > '~' {
				return nil, fmt.Errorf("s3: the value of metadata %s is not printable ASCII", name)
			}
		}
		h.Set("X-Amz-Meta-"+name, v)
	}
	return h, nil
}

// Put writes size bytes of body as the object at key. An object larger
// than a part goes up in parts (a multipart upload), each part hashed and
// sent from body in turn, so nothing is held in memory. A failed multipart
// upload is aborted, but for one whose start got no answer, which has no ID
// to abort: a lifecycle rule of the bucket (AbortIncompleteMultipartUpload)
// removes its parts. body must not change during the call.
func (c *Client) Put(ctx context.Context, key string, body io.ReaderAt, size int64, opt PutOptions) error {
	_, err := c.PutObject(ctx, key, body, size, opt)
	return err
}

// PutObject is Put, and gives the ETag the store answered for the object
// it wrote.
func (c *Client) PutObject(ctx context.Context, key string, body io.ReaderAt, size int64, opt PutOptions) (etag string, err error) {
	sent := false // the request that writes the object
	defer func() {
		if err != nil && !sent {
			err = NotSent(err)
		}
	}()
	if err := checkKey(key); err != nil {
		return "", err
	}
	if size < 0 {
		return "", fmt.Errorf("s3: PUT %s: a size of %d", key, size)
	}
	h, err := opt.header()
	if err != nil {
		return "", err
	}
	multipart := size > c.partSize || opt.Multipart && size > 0
	switch {
	case opt.IfMatch != nil && opt.IfNoneMatch:
		return "", fmt.Errorf("s3: PUT %s: both If-Match and If-None-Match", key)
	case opt.IfMatch != nil && *opt.IfMatch == "":
		return "", fmt.Errorf("s3: PUT %s: If-Match with no ETag", key)
	case opt.IfMatch != nil && multipart:
		return "", fmt.Errorf("s3: PUT %s: If-Match with a multipart upload", key)
	}
	if multipart {
		return c.putParts(ctx, key, body, size, opt, h, &sent)
	}
	var hash string
	if opt.SHA256 != nil {
		hash, err = hashOf(body, 0, size)
		if err == nil && hash != hex.EncodeToString(opt.SHA256[:]) {
			return "", fmt.Errorf("s3: PUT %s: %w: read %s, not %x", key, ErrBodyChanged, hash, opt.SHA256[:])
		}
	} else {
		hash, err = sumOf(body, 0, size)
	}
	if err != nil {
		return "", fmt.Errorf("s3: PUT %s: reading the body: %w", key, err)
	}
	if opt.IfNoneMatch {
		h.Set("If-None-Match", "*")
	}
	if opt.IfMatch != nil {
		h.Set("If-Match", *opt.IfMatch)
	}
	sent = true
	resp, err := c.do(ctx, request{op: "PUT", method: http.MethodPut, key: key, header: h, body: body, size: size, hash: hash, once: opt.Once})
	if err != nil {
		return "", err
	}
	etag = resp.Header.Get("ETag")
	done(resp)
	return etag, nil
}

// PutBytes writes b, held in memory, as the object at key in one PUT. The
// request is signed with opt.SHA256, which must be set: the SHA-256 the
// caller computed of these bytes when it checked them. b is not hashed
// again, and each try sends b as it is, so the object is the bytes the
// caller checked even on a store that does not check the SHA-256 of a
// body. b must not change during the call. One larger than a part is
// refused: it goes up in parts with PutObject.
func (c *Client) PutBytes(ctx context.Context, key string, b []byte, opt PutOptions) (etag string, err error) {
	switch {
	case opt.SHA256 == nil:
		return "", fmt.Errorf("s3: PUT %s: PutBytes with no SHA-256", key)
	case opt.Multipart || int64(len(b)) > c.partSize:
		return "", fmt.Errorf("s3: PUT %s: PutBytes of %d bytes in parts", key, len(b))
	}
	return c.PutObject(ctx, key, summedBytes{bytes.NewReader(b), *opt.SHA256, int64(len(b))}, int64(len(b)), opt.trusted())
}

// summedBytes is bytes in memory whose SHA-256 the caller gave.
type summedBytes struct {
	*bytes.Reader
	sum  [sha256.Size]byte
	size int64
}

func (s summedBytes) SHA256(off, n int64) ([sha256.Size]byte, bool) {
	return s.sum, off == 0 && n == s.size
}

// trusted is o without SHA256, which PutBytes signs with as it is given.
func (o PutOptions) trusted() PutOptions {
	o.SHA256 = nil
	return o
}

// putParts writes the object in parts: at most 10000, of partSize or more.
// It sets sent as it sends the completion, the request that writes the
// object, the only one opt.Once sends once.
func (c *Client) putParts(ctx context.Context, key string, body io.ReaderAt, size int64, opt PutOptions, h http.Header, sent *bool) (etag string, err error) {
	partSize := max(c.partSize, (size+9999)/10000)
	id, shown, err := c.createUpload(ctx, key, h, false)
	if err != nil {
		return "", err
	}
	defer func() {
		if err == nil {
			return
		}
		// Parts left behind are billed until aborted, also when ctx is done.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if aerr := c.abortUpload(actx, key, id, false); aerr != nil {
			err = fmt.Errorf("%w (and the upload %s was not aborted: %v)", err, shown, aerr)
		}
	}()

	var parts []Part
	var whole hash.Hash // of the parts as read, with opt.SHA256
	if opt.SHA256 != nil {
		whole = sha256.New()
	}
	for off := int64(0); off < size; off += partSize {
		n := min(partSize, size-off)
		num := len(parts) + 1
		var partHash string
		if whole != nil {
			partHash, err = hashInto(whole, body, off, n)
		} else {
			partHash, err = sumOf(body, off, n)
		}
		if err != nil {
			return "", fmt.Errorf("s3: UploadPart %s: reading the body: %w", key, err)
		}
		partETag, err := c.uploadPart(ctx, key, id, num, body, off, n, partHash, false)
		if err != nil {
			return "", err
		}
		parts = append(parts, Part{num, partETag})
	}
	if whole != nil {
		if got := whole.Sum(nil); !bytes.Equal(got, opt.SHA256[:]) {
			return "", fmt.Errorf("s3: CompleteMultipartUpload %s: %w: read %x, not %x", key, ErrBodyChanged, got, opt.SHA256[:])
		}
	}
	*sent = true
	return c.completeUpload(ctx, key, id, parts, opt.IfNoneMatch, opt.Once)
}

// Part is a part of a multipart upload, as its completion names it.
type Part struct {
	PartNumber int
	ETag       string
}

// The steps of a multipart upload, for a caller that sends each itself,
// such as a probe of what the store checks. Each request is sent once,
// never again after an error. PutObject sends large objects in parts by
// itself.

// CreateMultipartUpload begins a multipart upload of key, with the
// metadata of opt, and gives its ID.
func (c *Client) CreateMultipartUpload(ctx context.Context, key string, opt PutOptions) (uploadID string, err error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	h, err := opt.header()
	if err != nil {
		return "", err
	}
	id, _, err := c.createUpload(ctx, key, h, true)
	return id, err
}

// UploadPart sends body as part num of the upload, signed with sum as it
// is given, and gives the ETag of the part.
func (c *Client) UploadPart(ctx context.Context, key, uploadID string, num int, body []byte, sum [sha256.Size]byte) (etag string, err error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	return c.uploadPart(ctx, key, uploadID, num, bytes.NewReader(body), 0, int64(len(body)), hex.EncodeToString(sum[:]), true)
}

// CompleteMultipartUpload makes the object of the parts, only if the key
// has none when ifNoneMatch, and gives its ETag.
func (c *Client) CompleteMultipartUpload(ctx context.Context, key, uploadID string, parts []Part, ifNoneMatch bool) (etag string, err error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	return c.completeUpload(ctx, key, uploadID, parts, ifNoneMatch, true)
}

// AbortMultipartUpload ends the upload and drops its parts.
func (c *Client) AbortMultipartUpload(ctx context.Context, key, uploadID string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	return c.abortUpload(ctx, key, uploadID, true)
}

// createUpload begins a multipart upload and gives its ID, and the ID as
// an error may show it.
func (c *Client) createUpload(ctx context.Context, key string, h http.Header, once bool) (id, shown string, err error) {
	resp, err := c.do(ctx, request{op: "CreateMultipartUpload", method: http.MethodPost, key: key, query: query("uploads", ""), header: h, once: once})
	if err != nil {
		return "", "", err
	}
	var created struct{ UploadId string }
	err = readXML(resp, 64<<10, &created)
	done(resp)
	if err != nil || created.UploadId == "" {
		return "", "", fmt.Errorf("s3: CreateMultipartUpload %s: no upload ID in the answer (%v)", key, err)
	}
	return created.UploadId, scrub(resp.Request, created.UploadId), nil
}

// uploadPart sends n bytes of body from off, whose SHA-256 is hash, as
// part num, and gives its ETag.
func (c *Client) uploadPart(ctx context.Context, key, id string, num int, body io.ReaderAt, off, n int64, hash string, once bool) (string, error) {
	resp, err := c.do(ctx, request{op: "UploadPart", method: http.MethodPut, key: key,
		query: query("partNumber", strconv.Itoa(num), "uploadId", id), body: body, off: off, size: n, hash: hash, once: once})
	if err != nil {
		return "", err
	}
	etag := resp.Header.Get("ETag")
	done(resp)
	if etag == "" {
		return "", fmt.Errorf("s3: UploadPart %s: no ETag in the answer of part %d", key, num)
	}
	return etag, nil
}

// completeUpload makes the object of the parts and gives its ETag.
func (c *Client) completeUpload(ctx context.Context, key, id string, parts []Part, ifNoneMatch, once bool) (string, error) {
	doc, err := xml.Marshal(struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Parts   []Part   `xml:"Part"`
	}{Parts: parts})
	if err != nil {
		return "", err
	}
	ch := http.Header{}
	if ifNoneMatch {
		ch.Set("If-None-Match", "*")
	}
	sum := sha256.Sum256(doc)
	resp, err := c.do(ctx, request{op: "CompleteMultipartUpload", method: http.MethodPost, key: key, query: query("uploadId", id),
		header: ch, body: bytes.NewReader(doc), size: int64(len(doc)), hash: hex.EncodeToString(sum[:]), once: once})
	if err != nil {
		return "", err
	}
	defer done(resp)
	// The store can answer 200 and still fail: the error is then the body.
	answer, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", fmt.Errorf("s3: CompleteMultipartUpload %s: %w: %w", key, ErrNoAnswer, err)
	}
	var root struct {
		XMLName xml.Name
		ETag    string
	}
	if xml.Unmarshal(answer, &root) != nil || root.XMLName.Local != "CompleteMultipartUploadResult" {
		return "", c.errorOf(resp, "CompleteMultipartUpload", key, answer)
	}
	return root.ETag, nil
}

// abortUpload ends the upload.
func (c *Client) abortUpload(ctx context.Context, key, id string, once bool) error {
	resp, err := c.do(ctx, request{op: "AbortMultipartUpload", method: http.MethodDelete, key: key, query: query("uploadId", id), once: once})
	if err != nil {
		return err
	}
	done(resp)
	return nil
}

// Get reads the object at key: n bytes from byte off, or all from off when
// n < 0. The answer is shorter than n only when the object ends first. A
// range that starts at or past the end, also of an empty object, fails
// with a 416. The caller closes the reader.
func (c *Client) Get(ctx context.Context, key string, off, n int64) (io.ReadCloser, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	if off < 0 || n == 0 {
		return nil, fmt.Errorf("s3: GET %s: %d bytes from %d", key, n, off)
	}
	h := http.Header{}
	ranged := off > 0 || n > 0
	if ranged {
		r := "bytes=" + strconv.FormatInt(off, 10) + "-"
		if n > 0 {
			r += strconv.FormatInt(off+n-1, 10)
		}
		h.Set("Range", r)
	}
	resp, err := c.do(ctx, request{op: "GET", method: http.MethodGet, key: key, header: h})
	if err != nil {
		return nil, err
	}
	if ranged {
		// A store that ignores the range, or cuts it short, would give other
		// bytes than asked.
		start, end, total, ok := contentRange(resp.Header.Get("Content-Range"))
		want := total - 1
		if n > 0 {
			want = min(off+n-1, total-1)
		}
		if resp.StatusCode != http.StatusPartialContent || !ok || start != off || end != want ||
			resp.ContentLength >= 0 && resp.ContentLength != end-start+1 {
			done(resp)
			return nil, fmt.Errorf("s3: GET %s: asked for bytes from %d, got %d %q", key, off, resp.StatusCode, scrub(resp.Request, resp.Header.Get("Content-Range")))
		}
	}
	return resp.Body, nil
}

// Range is what a ranged GET gave: the bytes of the range, and of the
// whole object its size (from Content-Range), ETag and metadata.
type Range struct {
	Body     []byte
	Size     int64
	ETag     string
	Metadata map[string]string // by the names given to Put
}

// GetRange reads n bytes of the object at key from byte off, fewer only
// when the object ends first. A range that starts at or past the end,
// also of an empty object, fails with a 416. An answer that is not the
// range asked for, or that holds fewer bytes than it says, is an error.
func (c *Client) GetRange(ctx context.Context, key string, off, n int64) (Range, error) {
	if err := checkKey(key); err != nil {
		return Range{}, err
	}
	if off < 0 || n <= 0 {
		return Range{}, fmt.Errorf("s3: GET %s: %d bytes from %d", key, n, off)
	}
	h := http.Header{}
	h.Set("Range", "bytes="+strconv.FormatInt(off, 10)+"-"+strconv.FormatInt(off+n-1, 10))
	resp, err := c.do(ctx, request{op: "GET", method: http.MethodGet, key: key, header: h})
	if err != nil {
		return Range{}, err
	}
	defer resp.Body.Close()
	start, end, total, ok := contentRange(resp.Header.Get("Content-Range"))
	if resp.StatusCode != http.StatusPartialContent || !ok || start != off || end != min(off+n-1, total-1) ||
		resp.ContentLength >= 0 && resp.ContentLength != end-start+1 {
		return Range{}, fmt.Errorf("s3: GET %s: asked for %d bytes from %d, got %d %q", key, n, off, resp.StatusCode, scrub(resp.Request, resp.Header.Get("Content-Range")))
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, end-start+1))
	if err != nil {
		return Range{}, fmt.Errorf("s3: GET %s: %w: %w", key, ErrNoAnswer, err)
	}
	if int64(len(b)) != end-start+1 {
		return Range{}, fmt.Errorf("s3: GET %s: %w: %d bytes of %d", key, ErrNoAnswer, len(b), end-start+1)
	}
	return Range{Body: b, Size: total, ETag: resp.Header.Get("ETag"), Metadata: metadataOf(resp.Header)}, nil
}

// metadataOf is the metadata the headers h of an answer carry.
func metadataOf(h http.Header) map[string]string {
	m := map[string]string{}
	for name, vs := range h {
		if k, ok := strings.CutPrefix(strings.ToLower(name), "x-amz-meta-"); ok && len(vs) > 0 {
			m[k] = vs[0]
		}
	}
	return m
}

// GetObject reads the whole object at key and its ETag. An object larger
// than limit bytes is an error.
func (c *Client) GetObject(ctx context.Context, key string, limit int64) (body []byte, etag string, err error) {
	if err := checkKey(key); err != nil {
		return nil, "", err
	}
	resp, err := c.do(ctx, request{op: "GET", method: http.MethodGet, key: key})
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	body, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, "", fmt.Errorf("s3: GET %s: %w: %w", key, ErrNoAnswer, err)
	}
	if int64(len(body)) > limit {
		return nil, "", fmt.Errorf("s3: GET %s: larger than %d bytes", key, limit)
	}
	return body, resp.Header.Get("ETag"), nil
}

// GetObjectIfNoneMatch reads the whole object at key unless its ETag is
// etag (If-None-Match). An answer of 304 says it is: modified is false,
// with no body and the ETag given. Otherwise it is GetObject. A store
// that ignores the condition answers 200 with the same ETag: the caller
// compares the ETags too. An empty etag is refused, and nothing is sent.
func (c *Client) GetObjectIfNoneMatch(ctx context.Context, key, etag string, limit int64) (body []byte, newETag string, modified bool, err error) {
	if err := checkKey(key); err != nil {
		return nil, "", false, err
	}
	if etag == "" {
		return nil, "", false, fmt.Errorf("s3: GET %s: If-None-Match with no ETag", key)
	}
	h := http.Header{}
	h.Set("If-None-Match", etag)
	resp, err := c.do(ctx, request{op: "GET", method: http.MethodGet, key: key, header: h, notModified: true})
	if err != nil {
		return nil, "", false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		// The ETag a 304 carries, when it carries one, is the object's.
		if got := resp.Header.Get("ETag"); got != "" && got != etag {
			return nil, "", false, fmt.Errorf("s3: GET %s: 304 to If-None-Match %s names the ETag %s", key, etag, scrub(resp.Request, got))
		}
		return nil, etag, false, nil
	}
	body, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, "", false, fmt.Errorf("s3: GET %s: %w: %w", key, ErrNoAnswer, err)
	}
	if int64(len(body)) > limit {
		return nil, "", false, fmt.Errorf("s3: GET %s: larger than %d bytes", key, limit)
	}
	return body, resp.Header.Get("ETag"), true, nil
}

// contentRange reads "bytes <start>-<end>/<total>".
func contentRange(s string) (start, end, total int64, ok bool) {
	r, ok := strings.CutPrefix(s, "bytes ")
	if !ok {
		return 0, 0, 0, false
	}
	r, t, ok := strings.Cut(r, "/")
	if !ok {
		return 0, 0, 0, false
	}
	a, b, ok := strings.Cut(r, "-")
	if !ok {
		return 0, 0, 0, false
	}
	start, err1 := parseInt(a)
	end, err2 := parseInt(b)
	total, err3 := parseInt(t)
	return start, end, total, err1 == nil && err2 == nil && err3 == nil && start <= end && end < total
}

// Delete deletes the object at key. A key with no object is no error.
func (c *Client) Delete(ctx context.Context, key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	resp, err := c.do(ctx, request{op: "DELETE", method: http.MethodDelete, key: key})
	if err != nil {
		return err
	}
	done(resp)
	return nil
}

// Object is an object as a list gives it.
type Object struct {
	Key          string
	Size         int64
	LastModified time.Time
	ETag         string
}

// List gives the objects whose keys start with prefix and come after
// startAfter (when not empty), in key order, a page of up to 1000 at a
// time. It stops at the first error.
func (c *Client) List(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		last, token := startAfter, ""
		var prev Object // the last object given
		for {
			kv := []string{"list-type", "2"}
			if c.listPage > 0 {
				kv = append(kv, "max-keys", strconv.Itoa(c.listPage))
			}
			if prefix != "" {
				kv = append(kv, "prefix", prefix)
			}
			if token != "" {
				kv = append(kv, "continuation-token", token)
			} else if startAfter != "" {
				kv = append(kv, "start-after", startAfter)
			}
			resp, err := c.do(ctx, request{op: "LIST", method: http.MethodGet, key: "", query: query(kv...)})
			if err != nil {
				yield(Object{}, err)
				return
			}
			var page struct {
				IsTruncated           bool
				NextContinuationToken string
				Contents              []Object
			}
			err = readXML(resp, 16<<20, &page)
			done(resp)
			if err != nil {
				yield(Object{}, fmt.Errorf("s3: LIST %s: %w", prefix, err))
				return
			}
			fresh := 0 // the objects of the page not given before
			for _, o := range page.Contents {
				// MinIO lists an object twice in a row at times while
				// objects are written: the same object again says nothing
				// new.
				if prev.Key != "" && o.Key == prev.Key && o.Size == prev.Size &&
					o.ETag == prev.ETag && o.LastModified.Equal(prev.LastModified) {
					continue
				}
				// Checked so that a store that loops or skips is an error,
				// not a wrong list.
				if !strings.HasPrefix(o.Key, prefix) || o.Key <= last {
					yield(Object{}, fmt.Errorf("s3: LIST %s: key %q out of order after %q", prefix, scrub(resp.Request, o.Key), scrub(resp.Request, last)))
					return
				}
				last, prev = o.Key, o
				fresh++
				if !yield(o, nil) {
					return
				}
			}
			if !page.IsTruncated {
				return
			}
			if page.NextContinuationToken == "" || page.NextContinuationToken == token {
				yield(Object{}, errors.New("s3: LIST "+prefix+": a truncated page with no new continuation token"))
				return
			}
			// A page of repeats only would let a store loop on new tokens.
			if len(page.Contents) > 0 && fresh == 0 {
				yield(Object{}, errors.New("s3: LIST "+prefix+": a truncated page with no new key"))
				return
			}
			token = page.NextContinuationToken
		}
	}
}

// Info is what Head gives of an object.
type Info struct {
	Size         int64
	LastModified time.Time
	ETag         string
	Metadata     map[string]string // by the names given to Put
}

// Head reads the size and metadata of the object at key. Its 404 is
// ErrNotFound: a HEAD answer has no body to say NoSuchKey, so a missing
// bucket reads the same.
func (c *Client) Head(ctx context.Context, key string) (Info, error) {
	return c.head(ctx, key, false)
}

// HeadOnce is Head sent one time, never again after an error: for a
// caller that sends a write once, reads the key after it to tell what
// became of it, and sends the two again itself.
func (c *Client) HeadOnce(ctx context.Context, key string) (Info, error) {
	return c.head(ctx, key, true)
}

func (c *Client) head(ctx context.Context, key string, once bool) (Info, error) {
	if err := checkKey(key); err != nil {
		return Info{}, err
	}
	resp, err := c.do(ctx, request{op: "HEAD", method: http.MethodHead, key: key, once: once})
	if err != nil {
		var e *Error
		if errors.As(err, &e) && e.StatusCode == http.StatusNotFound && e.Code == "" {
			e.Code = "NoSuchKey"
		}
		return Info{}, err
	}
	done(resp)
	info := Info{Size: resp.ContentLength, ETag: resp.Header.Get("ETag"), Metadata: metadataOf(resp.Header)}
	if t, err := http.ParseTime(resp.Header.Get("Last-Modified")); err == nil {
		info.LastModified = t
	}
	return info, nil
}

// CreateBucket makes the client's bucket, in its region.
func (c *Client) CreateBucket(ctx context.Context) error {
	r := request{op: "CreateBucket", method: http.MethodPut}
	if c.region != "" && c.region != "us-east-1" && c.region != "auto" {
		b := []byte("<CreateBucketConfiguration><LocationConstraint>" + c.region + "</LocationConstraint></CreateBucketConfiguration>")
		sum := sha256.Sum256(b)
		r.body, r.size, r.hash = bytes.NewReader(b), int64(len(b)), hex.EncodeToString(sum[:])
	}
	resp, err := c.do(ctx, r)
	if err != nil {
		return err
	}
	done(resp)
	return nil
}
