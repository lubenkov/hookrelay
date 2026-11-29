package delivery

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lubenkov/hookrelay/internal/security"
)

const (
	maxResponseSnippet = 4096
	maxResponseDrain   = 64 << 10
)

type Target struct {
	DeliveryID         string
	EventID            string
	URL                string
	PrimarySecret      string
	SecondarySecret    string
	SecondaryExpiresAt *time.Time
	Payload            []byte
	ContentType        string
	Attempt            int
	Timeout            time.Duration
}

type Result struct {
	StatusCode int
	Duration   time.Duration
}

type Sender struct {
	client *http.Client
	now    func() time.Time
}

func NewSender(client *http.Client) *Sender {
	return &Sender{client: client, now: time.Now}
}

func (s *Sender) Send(ctx context.Context, target Target) (Result, error) {
	started := time.Now()
	timeout := target.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	requestCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	contentType := target.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, target.URL, bytes.NewReader(target.Payload))
	if err != nil {
		return Result{Duration: time.Since(started)}, fmt.Errorf("build request: %w", err)
	}
	request.Header.Set("Content-Type", contentType)
	request.Header.Set("User-Agent", "hookrelay/1")
	request.Header.Set("X-Webhook-Signature", security.SignatureHeader(target.PrimarySecret, target.SecondarySecret, target.SecondaryExpiresAt, s.now(), target.Payload))
	request.Header.Set("X-Hookrelay-Delivery", target.DeliveryID)
	request.Header.Set("X-Hookrelay-Event", target.EventID)
	request.Header.Set("X-Hookrelay-Attempt", strconv.Itoa(target.Attempt))
	response, err := s.client.Do(request)
	duration := time.Since(started)
	if err != nil {
		return Result{Duration: duration}, fmt.Errorf("send request: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	body := readAndDrain(response.Body)
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		snippet := strings.TrimSpace(string(body))
		if snippet == "" {
			return Result{StatusCode: response.StatusCode, Duration: duration}, fmt.Errorf("receiver returned HTTP %d", response.StatusCode)
		}
		return Result{StatusCode: response.StatusCode, Duration: duration}, fmt.Errorf("receiver returned HTTP %d: %s", response.StatusCode, snippet)
	}
	return Result{StatusCode: response.StatusCode, Duration: duration}, nil
}

func readAndDrain(body io.Reader) []byte {
	snippet, _ := io.ReadAll(io.LimitReader(body, maxResponseSnippet))
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxResponseDrain-maxResponseSnippet))
	return snippet
}
