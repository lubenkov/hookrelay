package delivery

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lubenkov/hookrelay/internal/security"
)

func testSender(t *testing.T) *Sender {
	t.Helper()
	dialer := security.NewDialer(security.Policy{AllowLoopback: true}, 5*time.Second, nil)
	return NewSender(security.NewHTTPClient(dialer, 5*time.Second))
}

func TestSenderSignsRequestAndSucceedsOn2xx(t *testing.T) {
	t.Parallel()
	type capturedRequest struct {
		signature string
		body      string
	}
	captured := make(chan capturedRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		captured <- capturedRequest{signature: r.Header.Get("X-Webhook-Signature"), body: string(raw)}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	sender := testSender(t)
	sender.now = func() time.Time { return time.Unix(1700000000, 0) }
	result, err := sender.Send(context.Background(), Target{
		DeliveryID:    "delivery-1",
		EventID:       "event-1",
		URL:           server.URL,
		PrimarySecret: "primary-secret-1234",
		Payload:       []byte(`{"order_id":42}`),
		Attempt:       1,
		Timeout:       2 * time.Second,
	})
	if err != nil {
		t.Fatalf("send failed: %v", err)
	}
	if result.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected status: %d", result.StatusCode)
	}
	request := <-captured
	if request.body != `{"order_id":42}` {
		t.Fatalf("unexpected body: %s", request.body)
	}
	if !strings.HasPrefix(request.signature, "t=1700000000,v1=") {
		t.Fatalf("unexpected signature: %s", request.signature)
	}
}

func TestSenderTreatsRedirectAsFailure(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer server.Close()
	sender := testSender(t)
	result, err := sender.Send(context.Background(), Target{
		DeliveryID:    "delivery-1",
		EventID:       "event-1",
		URL:           server.URL,
		PrimarySecret: "primary-secret-1234",
		Payload:       []byte(`{}`),
		Attempt:       1,
		Timeout:       2 * time.Second,
	})
	if err == nil {
		t.Fatal("redirect must be treated as a failed delivery")
	}
	if result.StatusCode != http.StatusFound {
		t.Fatalf("unexpected status: %d", result.StatusCode)
	}
}

func TestReadAndDrainLimitsBody(t *testing.T) {
	t.Parallel()
	data := bytes.Repeat([]byte("x"), maxResponseDrain*2)
	reader := bytes.NewReader(data)
	snippet := readAndDrain(reader)
	if len(snippet) != maxResponseSnippet {
		t.Fatalf("expected %d snippet bytes, got %d", maxResponseSnippet, len(snippet))
	}
	if reader.Len() != len(data)-maxResponseDrain {
		t.Fatalf("expected %d unread bytes, got %d", len(data)-maxResponseDrain, reader.Len())
	}
}

func TestSenderLimitsErrorBody(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, strings.Repeat("e", 20000))
	}))
	defer server.Close()
	sender := testSender(t)
	_, err := sender.Send(context.Background(), Target{
		DeliveryID:    "delivery-1",
		EventID:       "event-1",
		URL:           server.URL,
		PrimarySecret: "primary-secret-1234",
		Payload:       []byte(`{}`),
		Attempt:       1,
		Timeout:       2 * time.Second,
	})
	if err == nil {
		t.Fatal("expected non-2xx error")
	}
	if len(err.Error()) > maxResponseSnippet+100 {
		t.Fatalf("error body was not limited: %d bytes", len(err.Error()))
	}
}
