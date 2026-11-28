package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func Sign(secret string, timestamp int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(timestamp, 10)))
	mac.Write([]byte("."))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func SignatureHeader(primarySecret, secondarySecret string, secondaryExpiresAt *time.Time, now time.Time, body []byte) string {
	timestamp := now.Unix()
	header := "t=" + strconv.FormatInt(timestamp, 10) + ",v1=" + Sign(primarySecret, timestamp, body)
	if secondarySecret != "" && secondaryExpiresAt != nil && now.Before(*secondaryExpiresAt) {
		header += ",v1=" + Sign(secondarySecret, timestamp, body)
	}
	return header
}

func ValidateTarget(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return &url.Error{Op: "validate", URL: raw, Err: errUnsupportedScheme}
	}
	if parsed.Host == "" {
		return &url.Error{Op: "validate", URL: raw, Err: errMissingHost}
	}
	if parsed.User != nil {
		return &url.Error{Op: "validate", URL: raw, Err: errUserInfo}
	}
	if strings.Contains(parsed.Host, " ") {
		return &url.Error{Op: "validate", URL: raw, Err: errMissingHost}
	}
	return nil
}

type targetError string

func (e targetError) Error() string {
	return string(e)
}

const (
	errUnsupportedScheme targetError = "unsupported URL scheme"
	errMissingHost       targetError = "missing URL host"
	errUserInfo          targetError = "URL user information is not allowed"
)
