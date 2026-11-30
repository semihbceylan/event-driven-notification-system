package httpapi

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/semihbceylan/event-driven-notification-system/internal/notification"
)

// escapedEmoji is how a client that escapes non-ASCII text (Python's json
// module does by default) sends one emoji: 12 bytes for one character, the
// worst case per character that our limits allow.
// It is built from parts so the source keeps the escape sequence itself,
// not the emoji it stands for.
var escapedEmoji = `\` + "ud83d" + `\` + "ude00"

func emojis(n int) string { return strings.Repeat(escapedEmoji, n) }

// worstCaseBatch builds 1000 items at their maximum lengths.
func worstCaseBatch(item func(i int) string) string {
	items := make([]string, notification.MaxBatchSize)
	for i := range items {
		items[i] = item(i)
	}
	return `{"notifications":[` + strings.Join(items, ",") + `]}`
}

// Every valid request must fit under its endpoint's body limit, however the
// client encodes its text; requests beyond the limit get a 413 that says
// what to do.
func TestBodyLimits(t *testing.T) {
	if testing.Short() {
		t.Skip("builds ~25 MB request bodies")
	}
	key := func(i int) string { return fmt.Sprintf("%04d", i) + emojis(notification.MaxIdempotencyKeyLength-4) }
	longAddress := strings.Repeat("a", 64) + "@" + strings.Repeat("b", 185) + ".com" // 254 characters

	tests := []struct {
		name, path, body string
		wantStatus       int
		wantMessage      string
	}{
		{
			name: "single email at the content limit, fully escaped",
			path: "/v1/notifications",
			body: fmt.Sprintf(`{"recipient":%q,"channel":"email","content":"%s"}`,
				longAddress, emojis(notification.MaxEmailLength)),
			wantStatus: http.StatusCreated,
		},
		{
			name:        "single request over 1 MB",
			path:        "/v1/notifications",
			body:        `{"recipient":"a@example.com","channel":"email","content":"` + strings.Repeat("a", 1<<20) + `"}`,
			wantStatus:  http.StatusRequestEntityTooLarge,
			wantMessage: "at most 1 MB",
		},
		{
			name: "1000 SMS at the limits, fully escaped",
			path: "/v1/notifications/batch",
			body: worstCaseBatch(func(i int) string {
				return fmt.Sprintf(`{"recipient":"+90555%07d","channel":"sms","content":"%s","priority":"normal","idempotency_key":"%s"}`,
					i, emojis(notification.MaxSMSLength), key(i))
			}),
			wantStatus: http.StatusCreated,
		},
		{
			name: "1000 push notifications at the limits, fully escaped",
			path: "/v1/notifications/batch",
			body: worstCaseBatch(func(i int) string {
				return fmt.Sprintf(`{"recipient":"%04d%s","channel":"push","content":"%s","priority":"normal","idempotency_key":"%s"}`,
					i, emojis(notification.MaxPushTokenLength-4), emojis(notification.MaxPushLength), key(i))
			}),
			wantStatus: http.StatusCreated,
		},
		{
			name: "1000 emails at the content limit, plain text",
			path: "/v1/notifications/batch",
			body: worstCaseBatch(func(i int) string {
				return fmt.Sprintf(`{"recipient":"user%d@example.com","channel":"email","content":"%s","idempotency_key":"order-%d"}`,
					i, strings.Repeat("a", notification.MaxEmailLength), i)
			}),
			wantStatus: http.StatusCreated,
		},
		{
			name:        "batch over 25 MB",
			path:        "/v1/notifications/batch",
			body:        `{"notifications":[{"recipient":"a@example.com","channel":"email","content":"` + strings.Repeat("a", 25<<20) + `"}]}`,
			wantStatus:  http.StatusRequestEntityTooLarge,
			wantMessage: "split it into smaller batches",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newTestServer(t)
			t.Logf("body: %.1f MB", float64(len(tc.body))/(1<<20))
			resp, body := do(t, http.MethodPost, srv.URL+tc.path, tc.body, nil)
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d; error: %v", resp.StatusCode, tc.wantStatus, body["error"])
			}
			if tc.wantMessage != "" {
				msg, _ := body["error"].(map[string]any)["message"].(string)
				if !strings.Contains(msg, tc.wantMessage) {
					t.Errorf("message %q does not mention %q", msg, tc.wantMessage)
				}
			}
		})
	}
}

func TestEmailAddressLengthLimit(t *testing.T) {
	srv, _ := newTestServer(t)
	tooLong := strings.Repeat("a", 64) + "@" + strings.Repeat("b", 186) + ".com" // 255 characters
	resp, body := do(t, http.MethodPost, srv.URL+"/v1/notifications",
		fmt.Sprintf(`{"recipient":%q,"channel":"email","content":"hi"}`, tooLong), nil)
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422; body: %v", resp.StatusCode, body)
	}
}
