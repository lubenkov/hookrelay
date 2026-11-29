package security

import (
	"strings"
	"testing"
	"time"
)

const (
	testPrimary   = "primary-secret-1234"
	testSecondary = "secondary-secret-5678"
	testBody      = `{"order_id":42}`
)

func TestSignatureFixedVector(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	header := SignatureHeader(testPrimary, "", nil, now, []byte(testBody))
	want := "t=1700000000,v1=9251993f321aa1babbc5ee7feb3b28038ca156ba826d06ac45fae169c4b5ffdd"
	if header != want {
		t.Fatalf("unexpected signature header\nwant: %s\n got: %s", want, header)
	}
}

func TestSignatureRotationIncludesBothValues(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	expires := now.Add(time.Hour)
	header := SignatureHeader(testPrimary, testSecondary, &expires, now, []byte(testBody))
	want := "t=1700000000,v1=9251993f321aa1babbc5ee7feb3b28038ca156ba826d06ac45fae169c4b5ffdd,v1=f95257280626c3b5e7cfa429805241bd6e33c1de42092fd50eeb2628a3e8e2d7"
	if header != want {
		t.Fatalf("unexpected rotation header\nwant: %s\n got: %s", want, header)
	}
	if count := strings.Count(header, "v1="); count != 2 {
		t.Fatalf("expected two signatures, got %d", count)
	}
}

func TestSignatureRotationExcludesExpiredSecondary(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	expires := now.Add(-time.Second)
	header := SignatureHeader(testPrimary, testSecondary, &expires, now, []byte(testBody))
	if count := strings.Count(header, "v1="); count != 1 {
		t.Fatalf("expected one signature, got %d", count)
	}
	if !strings.HasSuffix(header, Sign(testPrimary, now.Unix(), []byte(testBody))) {
		t.Fatalf("unexpected header: %s", header)
	}
}

func TestSignatureRequiresMatchingSecret(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	signature := Sign(testPrimary, now.Unix(), []byte(testBody))
	if signature == Sign("other-secret-0000", now.Unix(), []byte(testBody)) {
		t.Fatal("different secrets produced the same signature")
	}
	if signature == Sign(testPrimary, now.Unix(), []byte(`{"order_id":43}`)) {
		t.Fatal("different payloads produced the same signature")
	}
}
