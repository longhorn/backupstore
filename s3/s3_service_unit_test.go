package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/cockroachdb/errors"
)

func TestIsObjectNotFound(t *testing.T) {
	testCases := map[string]struct {
		err      error
		expected bool
	}{
		"missing key":         {err: &smithy.GenericAPIError{Code: "NoSuchKey"}, expected: true},
		"wrapped missing key": {err: fmt.Errorf("operation error: %w", &smithy.GenericAPIError{Code: "NoSuchKey"}), expected: true},
		"other API error":     {err: &smithy.GenericAPIError{Code: "SlowDown"}, expected: false},
		"transport error":     {err: errors.New("connection reset"), expected: false},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			if got := isObjectNotFound(testCase.err); got != testCase.expected {
				t.Fatalf("isObjectNotFound() = %v, expected %v", got, testCase.expected)
			}
		})
	}
}

// TestGetObjectMarksMissingKey verifies that GetObject marks a missing key as
// fs.ErrNotExist, which the block restore relies on to stop retrying, and
// leaves other API errors unmarked.
func TestGetObjectMarksMissingKey(t *testing.T) {
	testCases := map[string]struct {
		statusCode     int
		errorCode      string
		expectNotExist bool
	}{
		"missing key": {statusCode: http.StatusNotFound, errorCode: "NoSuchKey", expectNotExist: true},
		// A non-retryable code, so the SDK does not retry and slow the test.
		"other API error": {statusCode: http.StatusForbidden, errorCode: "AccessDenied", expectNotExist: false},
	}

	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(testCase.statusCode)
				_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>%s</Code><Message>test error</Message></Error>`, testCase.errorCode)
			}))
			defer server.Close()

			svc := newTestService(t, server.URL)

			_, err := svc.GetObject(context.Background(), "blocks/missing.blk")
			if err == nil {
				t.Fatal("expected an error, got nil")
			}
			// The mark is visible only to cockroachdb's errors.Is.
			if got := errors.Is(err, fs.ErrNotExist); got != testCase.expectNotExist {
				t.Fatalf("errors.Is(err, fs.ErrNotExist) = %v, expected %v: %v", got, testCase.expectNotExist, err)
			}
			if !strings.Contains(err.Error(), testCase.errorCode) {
				t.Fatalf("expected the error text to keep %q, got: %v", testCase.errorCode, err)
			}
		})
	}
}

// recordedRequest captures just enough information about an incoming request
// to assert which S3 operation (single PutObject vs multipart upload) was
// actually sent over the wire.
type recordedRequest struct {
	method string
	path   string
	query  string
	// authorization is the raw SigV4 Authorization header, which carries the
	// SignedHeaders list the request was signed over.
	authorization string
	// acceptEncoding is the `Accept-Encoding` value as it arrived on the wire.
	acceptEncoding string
}

// signedHeaders returns the SignedHeaders list from the SigV4 Authorization
// header, e.g. "host;x-amz-content-sha256;x-amz-date".
func (r recordedRequest) signedHeaders() string {
	for _, part := range strings.Split(r.authorization, " ") {
		part = strings.TrimSuffix(strings.TrimSpace(part), ",")
		if after, ok := strings.CutPrefix(part, "SignedHeaders="); ok {
			return after
		}
	}
	return ""
}

// fakeS3Server fakes just enough of the S3 API (PutObject,
// CreateMultipartUpload, UploadPart, CompleteMultipartUpload) to let the AWS
// SDK complete an upload, while recording every request it receives. This
// lets tests assert on the request shape without needing a real S3-compatible
// backend or credentials.
type fakeS3Server struct {
	*httptest.Server

	mu       sync.Mutex
	requests []recordedRequest
}

func newFakeS3Server() *fakeS3Server {
	f := &fakeS3Server{}
	f.Server = httptest.NewServer(http.HandlerFunc(f.handle))
	return f
}

func (f *fakeS3Server) handle(w http.ResponseWriter, r *http.Request) {
	// Drain the request body fully before responding. Otherwise the
	// connection may be closed with unread data still in flight, which some
	// HTTP clients (including the AWS SDK's transport) treat as a retryable
	// network error, causing the same logical request to be retried and
	// throwing off the request counts asserted below.
	_, _ = io.Copy(io.Discard, r.Body)

	f.mu.Lock()
	f.requests = append(f.requests, recordedRequest{
		method:         r.Method,
		path:           r.URL.Path,
		query:          r.URL.RawQuery,
		authorization:  r.Header.Get("Authorization"),
		acceptEncoding: r.Header.Get("Accept-Encoding"),
	})
	f.mu.Unlock()

	q := r.URL.Query()
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		// CreateMultipartUpload
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPut && q.Has("partNumber"):
		w.Header().Set("ETag", `"part-etag"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Has("uploadId"):
		// CompleteMultipartUpload
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult><Bucket>test-bucket</Bucket><Key>test-key</Key><ETag>"complete-etag"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodGet && q.Has("list-type"):
		// ListObjectsV2: reply with a credential error to exercise service.ListObjects error formatting.
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>InvalidAccessKeyId</Code><Message>The AWS Access Key Id you provided does not exist in our records.</Message><RequestId>deadbeefdeadbeef</RequestId></Error>`)
	case r.Method == http.MethodPut:
		w.Header().Set("ETag", `"put-etag"`)
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func (f *fakeS3Server) recordedRequests() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedRequest, len(f.requests))
	copy(out, f.requests)
	return out
}

// newTestService returns a service pointed at the given fake endpoint,
// without relying on real AWS credentials or a live S3-compatible backend.
func newTestService(t *testing.T, endpoint string) *service {
	t.Helper()

	t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
	t.Setenv("AWS_ENDPOINTS", endpoint)

	return &service{
		Region: "us-east-1",
		Bucket: "test-bucket",
	}
}

// TestWriteUsesSinglePutObjectForLargePayload is a regression test for large
// backup_*.cfg files (whose size grows with the number of blocks in a
// backup) being silently routed through a multipart upload once they cross
// the transfer manager's default 16 MiB MultipartUploadThreshold. Some S3-interop providers
// (e.g. Google Cloud Storage) reject that multipart request shape with
// SignatureDoesNotMatch, even though a plain PutObject request of the same
// object succeeds. It asserts that PutObjectAsSinglePart (used by
// BackupStoreDriver.Write, i.e. metadata and data blocks) always issues a
// single PutObject request, even for a payload well above that threshold.
func TestWriteUsesSinglePutObjectForLargePayload(t *testing.T) {
	server := newFakeS3Server()
	defer server.Close()

	svc := newTestService(t, server.URL)

	// 20 MiB payload: bigger than the transfer manager's default 16 MiB multipart threshold.
	payload := bytes.Repeat([]byte("a"), 20*1024*1024)

	if err := svc.PutObjectAsSinglePart(context.Background(), "backups/backup_test.cfg", bytes.NewReader(payload)); err != nil {
		t.Fatalf("PutObjectAsSinglePart failed: %v", err)
	}

	requests := server.recordedRequests()
	if len(requests) != 1 {
		t.Fatalf("expected exactly 1 request, got %d: %+v", len(requests), requests)
	}

	req := requests[0]
	if req.method != http.MethodPut {
		t.Fatalf("expected a single PUT request, got %s", req.method)
	}
	if strings.Contains(req.query, "uploads") || strings.Contains(req.query, "partNumber") || strings.Contains(req.query, "uploadId") {
		t.Fatalf("expected no multipart query parameters, got query %q", req.query)
	}
}

// TestPutObjectUsesMultipartForLargePayload documents the contrasting
// behavior of the multipart-capable PutObject path (used by Upload, e.g.
// single-file backups and system-backup bundles): a payload above the
// default 16 MiB threshold does go through
// CreateMultipartUpload/UploadPart/CompleteMultipartUpload.
func TestPutObjectUsesMultipartForLargePayload(t *testing.T) {
	server := newFakeS3Server()
	defer server.Close()

	svc := newTestService(t, server.URL)

	payload := bytes.Repeat([]byte("a"), 20*1024*1024)

	if err := svc.PutObject(context.Background(), "backups/large-file.bak", bytes.NewReader(payload)); err != nil {
		t.Fatalf("PutObject failed: %v", err)
	}

	var sawCreateMultipart, sawUploadPart, sawComplete bool
	for _, req := range server.recordedRequests() {
		switch {
		case req.method == http.MethodPost && strings.Contains(req.query, "uploads"):
			sawCreateMultipart = true
		case req.method == http.MethodPut && strings.Contains(req.query, "partNumber"):
			sawUploadPart = true
		case req.method == http.MethodPost && strings.Contains(req.query, "uploadId"):
			sawComplete = true
		}
	}

	if !sawCreateMultipart || !sawUploadPart || !sawComplete {
		t.Fatalf("expected a multipart upload sequence, got requests: %+v", server.recordedRequests())
	}
}

// TestPutObjectAsSinglePartRejectsOversizedPayload verifies that
// PutObjectAsSinglePart fails fast with a clear error, instead of sending a
// request that a single PutObject cannot fulfill, when the payload exceeds
// the 5 GiB single PutObject limit.
func TestPutObjectAsSinglePartRejectsOversizedPayload(t *testing.T) {
	server := newFakeS3Server()
	defer server.Close()

	svc := newTestService(t, server.URL)

	oversized := &fakeSizedReadSeeker{size: maxSinglePutObjectSize + 1}

	err := svc.PutObjectAsSinglePart(context.Background(), "backups/backup_test.cfg", oversized)
	if err == nil {
		t.Fatal("expected an error for an oversized payload, got nil")
	}
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected a clear size-limit error, got: %v", err)
	}

	if requests := server.recordedRequests(); len(requests) != 0 {
		t.Fatalf("expected no requests to be sent for an oversized payload, got: %+v", requests)
	}
}

// fakeSizedReadSeeker is an io.ReadSeeker stub that reports an arbitrary
// size via Seek(0, io.SeekEnd) without actually allocating that much memory,
// used to exercise the size-limit check without allocating multiple
// gigabytes in a unit test.
type fakeSizedReadSeeker struct {
	size int64
	pos  int64
}

func (f *fakeSizedReadSeeker) Read(p []byte) (int, error) {
	if f.pos >= f.size {
		return 0, fmt.Errorf("EOF")
	}
	n := int64(len(p))
	if remaining := f.size - f.pos; n > remaining {
		n = remaining
	}
	f.pos += n
	return int(n), nil
}

func (f *fakeSizedReadSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case 0: // io.SeekStart
		f.pos = offset
	case 1: // io.SeekCurrent
		f.pos += offset
	case 2: // io.SeekEnd
		f.pos = f.size + offset
	}
	return f.pos, nil
}

// TestListObjectsErrorMessageHasNoPointerAddresses is a regression test for longhorn/longhorn#13831: the list error must not leak aws.String pointer addresses that change every call.
func TestListObjectsErrorMessageHasNoPointerAddresses(t *testing.T) {
	server := newFakeS3Server()
	defer server.Close()

	svc := newTestService(t, server.URL)

	_, _, err := svc.ListObjects(context.Background(), "some/prefix/", "/")
	if err == nil {
		t.Fatal("expected ListObjects to fail against the fake credential-error backend")
	}

	msg := err.Error()
	if pointerAddressPattern.MatchString(msg) {
		t.Fatalf("error message leaks Go pointer address(es) %v: %s",
			pointerAddressPattern.FindAllString(msg, -1), msg)
	}

	if !strings.Contains(msg, "Bucket:test-bucket") ||
		!strings.Contains(msg, "Prefix:some/prefix/") ||
		!strings.Contains(msg, "Delimiter:/") {
		t.Fatalf("error message dropped the request parameters: %s", msg)
	}
}

var pointerAddressPattern = regexp.MustCompile(`0x[0-9a-fA-F]{6,}`)
