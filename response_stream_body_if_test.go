package fasthttp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/valyala/fasthttp/fasthttputil"
)

// streamBodyIfNextResponse follows a response on the wire, so a test can tell
// that the response before it was read to its last byte and no further.
const (
	streamBodyIfNextBody     = "next response"
	streamBodyIfNextResponse = "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n" + streamBodyIfNextBody
)

func neverStreamBody(*ResponseHeader) bool { return false }

func alwaysStreamBody(*ResponseHeader) bool { return true }

func requireNextResponse(t *testing.T, br *bufio.Reader) {
	t.Helper()

	var next Response
	if err := next.Read(br); err != nil {
		t.Fatalf("cannot read the next response: %v", err)
	}
	if body := string(next.Body()); body != streamBodyIfNextBody {
		t.Fatalf("unexpected next response body %q, want %q", body, streamBodyIfNextBody)
	}
}

func TestResponseStreamBodyIfFalseReadsLikeStreamBodyOff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		wire string
		// closeDelimited is set for a body that ends with the connection, so
		// that no response follows it.
		closeDelimited bool
		// hookCalls is 0 for a response without a body.
		hookCalls int
	}{
		{name: "fixed length", wire: "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789", hookCalls: 1},
		{name: "zero length", wire: "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", hookCalls: 1},
		{
			name:      "chunked",
			wire:      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n123456\r\n3\r\n789\r\n0\r\n\r\n",
			hookCalls: 1,
		},
		{
			name: "chunked with trailer",
			wire: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: Foo\r\n\r\n" +
				"9\r\n123456789\r\n0\r\nFoo: bar\r\n\r\n",
			hookCalls: 1,
		},
		{
			name:      "100 then 200",
			wire:      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789",
			hookCalls: 1,
		},
		{name: "204", wire: "HTTP/1.1 204 No Content\r\n\r\n"},
		{name: "304", wire: "HTTP/1.1 304 Not Modified\r\nContent-Length: 9\r\n\r\n"},
		{name: "101", wire: "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"},
		{name: "close delimited", wire: "HTTP/1.1 200 OK\r\n\r\n123456789", closeDelimited: true, hookCalls: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			wire := tc.wire
			if !tc.closeDelimited {
				wire += streamBodyIfNextResponse
			}

			var want Response
			wantReader := bufio.NewReader(strings.NewReader(wire))
			if err := want.Read(wantReader); err != nil {
				t.Fatalf("cannot read the response with StreamBody off: %v", err)
			}

			var got Response
			got.StreamBody = true
			hookCalls := 0
			got.StreamBodyIf = func(*ResponseHeader) bool {
				hookCalls++
				return false
			}
			gotReader := bufio.NewReader(strings.NewReader(wire))
			if err := got.Read(gotReader); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if hookCalls != tc.hookCalls {
				t.Fatalf("StreamBodyIf called %d times, want %d", hookCalls, tc.hookCalls)
			}
			if got.IsBodyStream() {
				t.Fatalf("unexpected body stream %T", got.BodyStream())
			}
			if g, w := string(got.bodyBytes()), string(want.bodyBytes()); g != w {
				t.Fatalf("unexpected body %q, want %q", g, w)
			}
			if g, w := got.StatusCode(), want.StatusCode(); g != w {
				t.Fatalf("unexpected status code %d, want %d", g, w)
			}
			if g, w := got.Header.ContentLength(), want.Header.ContentLength(); g != w {
				t.Fatalf("unexpected content length %d, want %d", g, w)
			}
			if g, w := got.ConnectionClose(), want.ConnectionClose(); g != w {
				t.Fatalf("unexpected connection close %t, want %t", g, w)
			}
			if g, w := string(got.Header.Peek("Foo")), string(want.Header.Peek("Foo")); g != w {
				t.Errorf("unexpected trailer %q, want %q", g, w)
			}

			if tc.closeDelimited {
				return
			}
			requireNextResponse(t, wantReader)
			requireNextResponse(t, gotReader)
		})
	}
}

func TestResponseStreamBodyIfFalseAppliesMaxBodySize(t *testing.T) {
	t.Parallel()

	for name, wire := range map[string]string{
		"fixed length":    "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789",
		"chunked":         "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n123456789\r\n0\r\n\r\n",
		"close delimited": "HTTP/1.1 200 OK\r\n\r\n123456789",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var resp Response
			resp.StreamBody = true
			resp.StreamBodyIf = neverStreamBody
			if err := resp.ReadLimitBody(bufio.NewReader(strings.NewReader(wire)), 8); !errors.Is(err, ErrBodyTooLarge) {
				t.Fatalf("unexpected error %v, want %v", err, ErrBodyTooLarge)
			}

			if err := resp.ReadLimitBody(bufio.NewReader(strings.NewReader(wire)), 9); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if body := string(resp.Body()); body != "123456789" {
				t.Fatalf("unexpected body %q", body)
			}
		})
	}
}

func TestResponseStreamBodyIfTrueStreamsBody(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wire           string
		trailer        string
		closeDelimited bool
	}{
		{name: "fixed length", wire: "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789"},
		{
			name: "chunked with trailer",
			wire: "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: Foo\r\n\r\n" +
				"9\r\n123456789\r\n0\r\nFoo: bar\r\n\r\n",
			trailer: "bar",
		},
		{name: "close delimited", wire: "HTTP/1.1 200 OK\r\n\r\n123456789", closeDelimited: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			wire := tc.wire
			if !tc.closeDelimited {
				wire += streamBodyIfNextResponse
			}

			var resp Response
			resp.StreamBody = true
			hookCalls := 0
			resp.StreamBodyIf = func(*ResponseHeader) bool {
				hookCalls++
				return true
			}
			br := bufio.NewReader(strings.NewReader(wire))
			// maxBodySize doesn't apply to a streamed body.
			if err := resp.ReadLimitBody(br, 8); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if hookCalls != 1 {
				t.Fatalf("StreamBodyIf called %d times, want 1", hookCalls)
			}
			if _, ok := resp.BodyStream().(*requestStream); !ok {
				t.Fatalf("unexpected body stream type %T", resp.BodyStream())
			}
			if body := resp.bodyBytes(); len(body) != 0 {
				t.Fatalf("response body was buffered: %q", body)
			}
			body, err := io.ReadAll(resp.BodyStream())
			if err != nil {
				t.Fatalf("unexpected body stream error: %v", err)
			}
			if string(body) != "123456789" {
				t.Fatalf("unexpected body %q", body)
			}
			if trailer := string(resp.Header.Peek("Foo")); trailer != tc.trailer {
				t.Fatalf("unexpected trailer %q, want %q", trailer, tc.trailer)
			}
			if err := resp.CloseBodyStream(); err != nil {
				t.Fatalf("unexpected close error: %v", err)
			}

			if !tc.closeDelimited {
				requireNextResponse(t, br)
			}
		})
	}
}

func TestResponseStreamBodyIfNotCalled(t *testing.T) {
	t.Parallel()

	const withBody = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789"

	tests := []struct {
		name string
		wire string
		read func(resp *Response, br *bufio.Reader) error
		body string
	}{
		{
			name: "StreamBody off",
			wire: withBody,
			read: func(resp *Response, br *bufio.Reader) error {
				resp.StreamBody = false
				return resp.Read(br)
			},
			body: "123456789",
		},
		{
			name: "SkipBody",
			wire: withBody,
			read: func(resp *Response, br *bufio.Reader) error {
				resp.SkipBody = true
				return resp.Read(br)
			},
		},
		{
			name: "HEAD",
			wire: "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n",
			read: func(resp *Response, br *bufio.Reader) error {
				return resp.readLimitBody(br, 0, true, false, true)
			},
		},
		{
			name: "CONNECT 2xx",
			wire: "HTTP/1.1 200 Connection established\r\n\r\n",
			read: func(resp *Response, br *bufio.Reader) error {
				return resp.readLimitBody(br, 0, false, true, true)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var resp Response
			resp.StreamBody = true
			resp.StreamBodyIf = func(header *ResponseHeader) bool {
				t.Errorf("StreamBodyIf called for a %d response", header.StatusCode())
				return true
			}
			if err := tc.read(&resp, bufio.NewReader(strings.NewReader(tc.wire))); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if resp.IsBodyStream() {
				t.Fatalf("unexpected body stream %T", resp.BodyStream())
			}
			if body := string(resp.Body()); body != tc.body {
				t.Fatalf("unexpected body %q, want %q", body, tc.body)
			}
		})
	}
}

func TestResponseStreamBodyIfSeesResponseHeader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		wire            string
		contentType     string
		statusCode      int
		contentLength   int
		connectionClose bool
	}{
		{
			name:          "fixed length",
			wire:          "HTTP/1.1 201 Created\r\nContent-Type: text/plain\r\nContent-Length: 9\r\n\r\n123456789",
			contentType:   "text/plain",
			statusCode:    StatusCreated,
			contentLength: 9,
		},
		{
			name: "chunked",
			wire: "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n" +
				"9\r\n123456789\r\n0\r\n\r\n",
			contentType:   "text/event-stream",
			statusCode:    StatusOK,
			contentLength: -1,
		},
		{
			name:            "close delimited",
			wire:            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n123456789",
			contentType:     "text/plain",
			statusCode:      StatusOK,
			contentLength:   -2,
			connectionClose: true,
		},
		{
			name: "after 100 Continue",
			wire: "HTTP/1.1 100 Continue\r\n\r\n" +
				"HTTP/1.1 404 Not Found\r\nContent-Type: text/html\r\nContent-Length: 9\r\n\r\n123456789",
			contentType:   "text/html",
			statusCode:    StatusNotFound,
			contentLength: 9,
		},
	}

	for _, tc := range tests {
		for _, stream := range []bool{false, true} {
			name := tc.name + "/buffer"
			if stream {
				name = tc.name + "/stream"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				var resp Response
				resp.StreamBody = true
				hookCalls := 0
				resp.StreamBodyIf = func(header *ResponseHeader) bool {
					hookCalls++
					if got := header.StatusCode(); got != tc.statusCode {
						t.Errorf("unexpected status code %d, want %d", got, tc.statusCode)
					}
					if got := string(header.ContentType()); got != tc.contentType {
						t.Errorf("unexpected content type %q, want %q", got, tc.contentType)
					}
					if got := header.ContentLength(); got != tc.contentLength {
						t.Errorf("unexpected content length %d, want %d", got, tc.contentLength)
					}
					if got := header.ConnectionClose(); got != tc.connectionClose {
						t.Errorf("unexpected connection close %t, want %t", got, tc.connectionClose)
					}
					return stream
				}
				if err := resp.Read(bufio.NewReader(strings.NewReader(tc.wire))); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if hookCalls != 1 {
					t.Fatalf("StreamBodyIf called %d times, want 1", hookCalls)
				}
				if resp.IsBodyStream() != stream {
					t.Fatalf("unexpected IsBodyStream %t, want %t", resp.IsBodyStream(), stream)
				}
				if body := string(resp.Body()); body != "123456789" {
					t.Fatalf("unexpected body %q", body)
				}
			})
		}
	}
}

func TestResponseStreamBodyIfReset(t *testing.T) {
	t.Parallel()

	var resp Response
	resp.StreamBodyIf = neverStreamBody
	resp.Reset()
	if resp.StreamBodyIf != nil {
		t.Fatal("Reset kept StreamBodyIf")
	}
}

func TestResponseStreamBodyIfCopyTo(t *testing.T) {
	t.Parallel()

	var src, dst Response
	src.StreamBodyIf = neverStreamBody
	src.CopyTo(&dst)
	if dst.StreamBodyIf != nil {
		t.Fatal("CopyTo copied StreamBodyIf")
	}
	if src.StreamBodyIf == nil {
		t.Fatal("CopyTo cleared the source's StreamBodyIf")
	}

	// CopyTo resets the destination, as it does for StreamBody.
	dst.StreamBodyIf = alwaysStreamBody
	src.StreamBodyIf = nil
	src.CopyTo(&dst)
	if dst.StreamBodyIf != nil {
		t.Fatal("CopyTo kept the destination's StreamBodyIf")
	}
}

func TestResponseStreamBodyIfClearedByFSError(t *testing.T) {
	t.Parallel()

	for _, keepHeaders := range []bool{false, true} {
		h := (&FS{FS: fstest.MapFS{}, KeepHeadersOnError: keepHeaders, SkipCache: true}).NewRequestHandler()

		var ctx RequestCtx
		ctx.Init(&Request{}, nil, TestLogger{t: t})
		ctx.Request.SetRequestURI("/missing")
		ctx.Response.StreamBodyIf = neverStreamBody
		h(&ctx)

		if status := ctx.Response.StatusCode(); status != StatusNotFound {
			t.Fatalf("KeepHeadersOnError=%t: unexpected status code %d", keepHeaders, status)
		}
		if ctx.Response.StreamBodyIf != nil {
			t.Fatalf("KeepHeadersOnError=%t: the error response kept StreamBodyIf", keepHeaders)
		}
	}
}

// startStreamBodyIfServer answers each request with the bytes respond returns
// for it, and closes the connection after them if respond says so. The
// returned dial counts the connections made to the server.
func startStreamBodyIfServer(
	t *testing.T, respond func(req *Request) (wire string, closeConn bool),
) (dial DialFunc, dials *atomic.Int32) {
	t.Helper()

	ln := fasthttputil.NewInmemoryListener()
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				br := bufio.NewReader(conn)
				var req Request
				for {
					if err := req.Read(br); err != nil {
						return
					}
					wire, closeConn := respond(&req)
					if _, err := io.WriteString(conn, wire); err != nil || closeConn {
						return
					}
				}
			}()
		}
	}()

	dials = &atomic.Int32{}
	dial = func(string) (net.Conn, error) {
		dials.Add(1)
		return ln.Dial()
	}
	return dial, dials
}

type streamBodyIfDoer interface {
	Do(req *Request, resp *Response) error
	DoTimeout(req *Request, resp *Response, timeout time.Duration) error
	DoDeadline(req *Request, resp *Response, deadline time.Time) error
}

type streamBodyIfClient struct {
	client interface {
		streamBodyIfDoer
		CloseIdleConnections()
	}
	name string
	// respStreamBody is set when the caller enables streaming on the Response.
	respStreamBody bool
}

// streamBodyIfClients are the ways to enable response streaming for a Do method.
func streamBodyIfClients(dial DialFunc) []streamBodyIfClient {
	return []streamBodyIfClient{
		{name: "Response.StreamBody", client: &HostClient{Addr: "example.com:80", Dial: dial}, respStreamBody: true},
		{
			name:   "HostClient.StreamResponseBody",
			client: &HostClient{Addr: "example.com:80", Dial: dial, StreamResponseBody: true},
		},
		{name: "Client.StreamResponseBody", client: &Client{Dial: dial, StreamResponseBody: true}},
	}
}

var streamBodyIfDoMethods = []struct {
	name string
	do   func(c streamBodyIfDoer, req *Request, resp *Response) error
}{
	{name: "Do", do: func(c streamBodyIfDoer, req *Request, resp *Response) error {
		return c.Do(req, resp)
	}},
	{name: "DoTimeout", do: func(c streamBodyIfDoer, req *Request, resp *Response) error {
		return c.DoTimeout(req, resp, testTimeout(5*time.Second))
	}},
	{name: "DoDeadline", do: func(c streamBodyIfDoer, req *Request, resp *Response) error {
		return c.DoDeadline(req, resp, time.Now().Add(testTimeout(5*time.Second)))
	}},
}

func TestClientStreamBodyIfFalseBuffersBodyAndReusesConnection(t *testing.T) {
	t.Parallel()

	for _, method := range streamBodyIfDoMethods {
		dial, dials := startStreamBodyIfServer(t, func(*Request) (string, bool) {
			return "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789", false
		})
		for _, tc := range streamBodyIfClients(dial) {
			t.Run(tc.name+"/"+method.name, func(t *testing.T) {
				t.Cleanup(tc.client.CloseIdleConnections)
				dials.Store(0)

				for range 2 {
					var req Request
					req.SetRequestURI("http://example.com/")
					var resp Response
					resp.StreamBody = tc.respStreamBody
					hookCalls := 0
					resp.StreamBodyIf = func(*ResponseHeader) bool {
						hookCalls++
						return false
					}
					if err := method.do(tc.client, &req, &resp); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if hookCalls != 1 {
						t.Fatalf("StreamBodyIf called %d times, want 1", hookCalls)
					}
					if resp.IsBodyStream() {
						t.Fatalf("unexpected body stream %T", resp.BodyStream())
					}
					if body := string(resp.Body()); body != "123456789" {
						t.Fatalf("unexpected body %q", body)
					}
				}

				// The connection went back to the pool when Do returned: the
				// caller has no body stream to close.
				if got := dials.Load(); got != 1 {
					t.Fatalf("buffered response connection was not reused: got %d dials", got)
				}
			})
		}
	}
}

func TestClientStreamBodyIfTrueStreamsBody(t *testing.T) {
	t.Parallel()

	for _, method := range streamBodyIfDoMethods {
		dial, dials := startStreamBodyIfServer(t, func(*Request) (string, bool) {
			return "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789", false
		})
		for _, tc := range streamBodyIfClients(dial) {
			t.Run(tc.name+"/"+method.name, func(t *testing.T) {
				t.Cleanup(tc.client.CloseIdleConnections)
				dials.Store(0)

				for range 2 {
					var req Request
					req.SetRequestURI("http://example.com/")
					var resp Response
					resp.StreamBody = tc.respStreamBody
					hookCalls := 0
					resp.StreamBodyIf = func(*ResponseHeader) bool {
						hookCalls++
						return true
					}
					if err := method.do(tc.client, &req, &resp); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if hookCalls != 1 {
						t.Fatalf("StreamBodyIf called %d times, want 1", hookCalls)
					}
					if _, ok := resp.BodyStream().(*clientStreamBody); !ok {
						t.Fatalf("unexpected body stream type %T", resp.BodyStream())
					}
					body, err := io.ReadAll(resp.BodyStream())
					if err != nil {
						t.Fatalf("unexpected body stream error: %v", err)
					}
					if string(body) != "123456789" {
						t.Fatalf("unexpected body %q", body)
					}
					if err := resp.CloseBodyStream(); err != nil {
						t.Fatalf("unexpected close error: %v", err)
					}
				}

				if got := dials.Load(); got != 1 {
					t.Fatalf("fully read response connection was not reused: got %d dials", got)
				}
			})
		}
	}
}

func TestClientStreamBodyIfDecidesPerResponse(t *testing.T) {
	t.Parallel()

	dial, dials := startStreamBodyIfServer(t, func(req *Request) (string, bool) {
		if string(req.URI().Path()) == "/events" {
			return "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n" +
				"9\r\ndata: 1\n\n\r\n0\r\n\r\n", false
		}
		return "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nsmall", false
	})
	client := HostClient{Addr: "example.com:80", Dial: dial}
	t.Cleanup(client.CloseIdleConnections)

	// The same Response serves every request: the client keeps its options.
	var resp Response
	resp.StreamBody = true
	resp.StreamBodyIf = func(header *ResponseHeader) bool {
		return bytes.Equal(header.ContentType(), []byte("text/event-stream"))
	}

	for _, path := range []string{"/small", "/events", "/small", "/events", "/small"} {
		var req Request
		req.SetRequestURI("http://example.com" + path)
		if err := client.Do(&req, &resp); err != nil {
			t.Fatalf("%s: unexpected error: %v", path, err)
		}
		if path == "/small" {
			if resp.IsBodyStream() {
				t.Fatalf("%s: unexpected body stream %T", path, resp.BodyStream())
			}
			if body := string(resp.Body()); body != "small" {
				t.Fatalf("%s: unexpected body %q", path, body)
			}
			continue
		}
		if !resp.IsBodyStream() {
			t.Fatalf("%s: the body was not streamed", path)
		}
		body, err := io.ReadAll(resp.BodyStream())
		if err != nil {
			t.Fatalf("%s: unexpected body stream error: %v", path, err)
		}
		if string(body) != "data: 1\n\n" {
			t.Fatalf("%s: unexpected body %q", path, body)
		}
		if err := resp.CloseBodyStream(); err != nil {
			t.Fatalf("%s: unexpected close error: %v", path, err)
		}
	}

	if got := dials.Load(); got != 1 {
		t.Fatalf("the connection was not reused: got %d dials", got)
	}
}

func TestClientStreamBodyIfMaxResponseBodySize(t *testing.T) {
	t.Parallel()

	for name, wire := range map[string]string{
		"fixed length": "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789",
		"chunked":      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n123456789\r\n0\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			dial, _ := startStreamBodyIfServer(t, func(*Request) (string, bool) { return wire, false })
			client := HostClient{Addr: "example.com:80", Dial: dial, MaxResponseBodySize: 8}
			t.Cleanup(client.CloseIdleConnections)

			var req Request
			req.SetRequestURI("http://example.com/")
			var resp Response
			resp.StreamBody = true
			hookCalls := 0
			resp.StreamBodyIf = func(*ResponseHeader) bool {
				hookCalls++
				return false
			}
			if err := client.Do(&req, &resp); !errors.Is(err, ErrBodyTooLarge) {
				t.Fatalf("unexpected error %v, want %v", err, ErrBodyTooLarge)
			}
			// ErrBodyTooLarge isn't retried.
			if hookCalls != 1 {
				t.Fatalf("StreamBodyIf called %d times, want 1", hookCalls)
			}

			// The limit doesn't apply to a streamed body.
			resp.StreamBodyIf = alwaysStreamBody
			if err := client.Do(&req, &resp); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			body, err := io.ReadAll(resp.BodyStream())
			if err != nil {
				t.Fatalf("unexpected body stream error: %v", err)
			}
			if string(body) != "123456789" {
				t.Fatalf("unexpected body %q", body)
			}
			if err := resp.CloseBodyStream(); err != nil {
				t.Fatalf("unexpected close error: %v", err)
			}
		})
	}
}

func TestClientStreamBodyIfNotCalledWithoutBody(t *testing.T) {
	t.Parallel()

	dial, dials := startStreamBodyIfServer(t, func(req *Request) (string, bool) {
		switch string(req.URI().Path()) {
		case "/head":
			return "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n", false
		case "/204":
			return "HTTP/1.1 204 No Content\r\n\r\n", false
		case "/304":
			return "HTTP/1.1 304 Not Modified\r\nContent-Length: 9\r\n\r\n", false
		default:
			return "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789", false
		}
	})
	client := HostClient{Addr: "example.com:80", Dial: dial}
	t.Cleanup(client.CloseIdleConnections)

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		// forceBuffering is what the Get and Post methods set.
		forceBuffering bool
	}{
		{name: "HEAD", method: MethodHead, path: "/head"},
		{name: "204", method: MethodGet, path: "/204"},
		{name: "304", method: MethodGet, path: "/304"},
		{name: "forced buffering", method: MethodGet, path: "/body", body: "123456789", forceBuffering: true},
	}
	for _, tc := range tests {
		var req Request
		req.Header.SetMethod(tc.method)
		req.SetRequestURI("http://example.com" + tc.path)
		req.forceResponseBodyBuffering = tc.forceBuffering
		var resp Response
		resp.StreamBody = true
		resp.StreamBodyIf = func(header *ResponseHeader) bool {
			t.Errorf("%s: StreamBodyIf called for a %d response", tc.name, header.StatusCode())
			return true
		}
		if err := client.Do(&req, &resp); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if resp.IsBodyStream() {
			t.Fatalf("%s: unexpected body stream %T", tc.name, resp.BodyStream())
		}
		if body := string(resp.Body()); body != tc.body {
			t.Fatalf("%s: unexpected body %q, want %q", tc.name, body, tc.body)
		}
	}

	if got := dials.Load(); got != 1 {
		t.Fatalf("the connection was not reused: got %d dials", got)
	}
}

func TestClientStreamBodyIfFalseBuffersCloseDelimitedBody(t *testing.T) {
	t.Parallel()

	dial, dials := startStreamBodyIfServer(t, func(*Request) (string, bool) {
		return "HTTP/1.1 200 OK\r\n\r\n123456789", true
	})
	client := HostClient{Addr: "example.com:80", Dial: dial}
	t.Cleanup(client.CloseIdleConnections)

	for range 2 {
		var req Request
		req.SetRequestURI("http://example.com/")
		var resp Response
		resp.StreamBody = true
		resp.StreamBodyIf = func(header *ResponseHeader) bool {
			if got := header.ContentLength(); got != -2 {
				t.Errorf("unexpected content length %d, want -2", got)
			}
			return false
		}
		if err := client.Do(&req, &resp); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.IsBodyStream() {
			t.Fatalf("unexpected body stream %T", resp.BodyStream())
		}
		if body := string(resp.Body()); body != "123456789" {
			t.Fatalf("unexpected body %q", body)
		}
		if got := resp.Header.ContentLength(); got != 9 {
			t.Fatalf("unexpected content length %d, want 9", got)
		}
	}

	// A connection whose close ended a body can't serve another request.
	if got := dials.Load(); got != 2 {
		t.Fatalf("unexpected dial count %d, want 2", got)
	}
}

// readSignalConn tells when the client has taken bytes off the connection.
type readSignalConn struct {
	net.Conn

	read chan<- struct{}
}

func (c *readSignalConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	select {
	case c.read <- struct{}{}:
	default:
	}
	return n, err
}

func TestClientStreamBodyIfFalseReadsTrailerBeforeNextResponse(t *testing.T) {
	t.Parallel()

	ln := fasthttputil.NewInmemoryListener()
	t.Cleanup(func() { _ = ln.Close() })

	// The server sends the trailer once the client has read the last chunk,
	// so the client has to wait for it: the trailer isn't in its read buffer,
	// which a connection going back to the pool drops.
	lastChunkRead := make(chan struct{}, 1)
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- func() error {
			conn, err := ln.Accept()
			if err != nil {
				return err
			}
			defer conn.Close()
			br := bufio.NewReader(conn)
			var req Request
			if err := req.Read(br); err != nil {
				return err
			}
			const untilLastChunk = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: Foo\r\n\r\n" +
				"9\r\n123456789\r\n0\r\n"
			if _, err := io.WriteString(conn, untilLastChunk); err != nil {
				return err
			}
			select {
			case <-lastChunkRead:
			case <-time.After(testTimeout(5 * time.Second)):
				return errors.New("the client did not read the last chunk")
			}
			if _, err := io.WriteString(conn, "Foo: bar\r\n\r\n"); err != nil {
				return err
			}
			if err := req.Read(br); err != nil {
				return err
			}
			_, err = io.WriteString(conn, streamBodyIfNextResponse)
			return err
		}()
	}()

	var dials atomic.Int32
	client := HostClient{
		Addr: "example.com:80",
		Dial: func(string) (net.Conn, error) {
			dials.Add(1)
			conn, err := ln.Dial()
			if err != nil {
				return nil, err
			}
			return &readSignalConn{Conn: conn, read: lastChunkRead}, nil
		},
		// A retry on a new connection would hide a response that was read
		// from the wrong place of this one.
		MaxIdemponentCallAttempts: 1,
	}
	t.Cleanup(client.CloseIdleConnections)

	var req Request
	req.SetRequestURI("http://example.com/trailer")
	var resp Response
	resp.StreamBody = true
	resp.StreamBodyIf = neverStreamBody
	if err := client.Do(&req, &resp); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.IsBodyStream() {
		t.Fatalf("unexpected body stream %T", resp.BodyStream())
	}
	if body := string(resp.Body()); body != "123456789" {
		t.Fatalf("unexpected body %q", body)
	}
	if trailer := string(resp.Header.Peek("Foo")); trailer != "bar" {
		t.Errorf("unexpected trailer %q, want %q", trailer, "bar")
	}

	req.SetRequestURI("http://example.com/next")
	if err := client.Do(&req, &resp); err != nil {
		t.Fatalf("unexpected error for the next request: %v", err)
	}
	if body := string(resp.Body()); body != streamBodyIfNextBody {
		t.Fatalf("unexpected next response body %q, want %q", body, streamBodyIfNextBody)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("the connection was not reused: got %d dials", got)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("unexpected server error: %v", err)
	}
}

func TestClientStreamBodyIfFalseRetriesBodyReadError(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	dial, dials := startStreamBodyIfServer(t, func(*Request) (string, bool) {
		if requests.Add(1) == 1 {
			// The connection closes in the middle of the body.
			return "HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nshort", true
		}
		return "HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nhello world", false
	})
	retries := 0
	client := HostClient{
		Addr:                      "example.com:80",
		Dial:                      dial,
		MaxIdemponentCallAttempts: 2,
		RetryIfErr: func(_ *Request, _ int, err error) (bool, bool) {
			retries++
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Errorf("unexpected retry error %v, want %v", err, io.ErrUnexpectedEOF)
			}
			return false, true
		},
	}
	t.Cleanup(client.CloseIdleConnections)

	var req Request
	req.SetRequestURI("http://example.com/")
	var resp Response
	resp.StreamBody = true
	hookCalls := 0
	resp.StreamBodyIf = func(*ResponseHeader) bool {
		hookCalls++
		return false
	}
	if err := client.Do(&req, &resp); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if body := string(resp.Body()); body != "hello world" {
		t.Fatalf("unexpected body %q", body)
	}
	if retries != 1 {
		t.Fatalf("RetryIfErr called %d times, want 1", retries)
	}
	// The retry asks again: its response is another one.
	if hookCalls != 2 {
		t.Fatalf("StreamBodyIf called %d times, want 2", hookCalls)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("unexpected dial count %d, want 2", got)
	}
}

func TestClientStreamBodyIfIsAskedForEachRedirect(t *testing.T) {
	t.Parallel()

	dial, dials := startStreamBodyIfServer(t, func(req *Request) (string, bool) {
		if string(req.URI().Path()) == "/first" {
			return "HTTP/1.1 302 Found\r\nLocation: /final\r\nContent-Length: 14\r\n\r\nfirst redirect", false
		}
		return "HTTP/1.1 200 OK\r\nContent-Length: 14\r\n\r\nfinal response", false
	})
	client := HostClient{Addr: "example.com:80", Dial: dial}
	t.Cleanup(client.CloseIdleConnections)

	var req Request
	req.SetRequestURI("http://example.com/first")
	var resp Response
	resp.StreamBody = true
	var statusCodes []int
	resp.StreamBodyIf = func(header *ResponseHeader) bool {
		statusCodes = append(statusCodes, header.StatusCode())
		return header.StatusCode() == StatusOK
	}
	if err := client.DoRedirects(&req, &resp, 1); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(statusCodes) != 2 || statusCodes[0] != StatusFound || statusCodes[1] != StatusOK {
		t.Fatalf("StreamBodyIf called for the status codes %v, want [%d %d]", statusCodes, StatusFound, StatusOK)
	}
	if !resp.IsBodyStream() {
		t.Fatal("the final response was not streamed")
	}
	body, err := io.ReadAll(resp.BodyStream())
	if err != nil {
		t.Fatalf("unexpected body stream error: %v", err)
	}
	if string(body) != "final response" {
		t.Fatalf("unexpected body %q", body)
	}
	if err := resp.CloseBodyStream(); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("the connection was not reused: got %d dials", got)
	}
}

func TestPipelineClientDoesNotCallStreamBodyIf(t *testing.T) {
	t.Parallel()

	for _, method := range streamBodyIfDoMethods {
		t.Run(method.name, func(t *testing.T) {
			t.Parallel()

			dial, _ := startStreamBodyIfServer(t, func(*Request) (string, bool) {
				return "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n123456789", false
			})
			client := PipelineClient{
				Addr:                "example.com:80",
				Dial:                dial,
				MaxIdleConnDuration: time.Second,
				Logger:              &testLogger{},
			}

			var req Request
			req.SetRequestURI("http://example.com/")
			var resp Response
			resp.StreamBody = true
			resp.StreamBodyIf = func(*ResponseHeader) bool {
				t.Error("PipelineClient called StreamBodyIf")
				return false
			}
			if err := method.do(&client, &req, &resp); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			// PipelineClient buffers the body and makes a stream of it.
			if body := string(resp.bodyBytes()); body != "123456789" {
				t.Fatalf("unexpected body %q", body)
			}
			if !resp.IsBodyStream() {
				t.Fatal("the buffered body has no body stream")
			}
			// The Response keeps its options, as it does with the other clients.
			if resp.StreamBodyIf == nil {
				t.Fatal("StreamBodyIf was lost")
			}
		})
	}
}
