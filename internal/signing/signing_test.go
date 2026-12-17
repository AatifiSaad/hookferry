package signing

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	secret := NewSecret()
	now := time.Now()
	ts := strconv.FormatInt(now.Unix(), 10)
	body := []byte(`{"amount":100}`)

	sig, err := Sign(secret, "evt_1", now, body)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		secret string
		id     string
		ts     string
		sig    string
		body   string
		now    time.Time
		want   error
	}{
		{"valid", secret, "evt_1", ts, sig, string(body), now, nil},
		{"valid among several", secret, "evt_1", ts, "v1,b2xk " + sig, string(body), now, nil},
		{"changed body", secret, "evt_1", ts, sig, `{"amount":999}`, now, ErrBadSignature},
		{"changed id", secret, "evt_2", ts, sig, string(body), now, ErrBadSignature},
		{"wrong secret", NewSecret(), "evt_1", ts, sig, string(body), now, ErrBadSignature},
		{"replayed later", secret, "evt_1", ts, sig, string(body), now.Add(time.Hour), ErrTooOld},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Verify(tt.secret, tt.id, tt.ts, tt.sig, []byte(tt.body), tt.now, 5*time.Minute)
			if !errors.Is(err, tt.want) {
				t.Errorf("got %v, want %v", err, tt.want)
			}
		})
	}
}

// Example from the Standard Webhooks specification. It proves our signatures
// work with other libraries, not only with our own Verify.
func TestSignMatchesStandardWebhooks(t *testing.T) {
	got, err := Sign(
		"whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
		"msg_p5jXN8AQM9LWM0D4loKWxJek",
		time.Unix(1614265330, 0),
		[]byte(`{"test": 2432232314}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	if want := "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
