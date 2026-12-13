package payments

import (
	"errors"
	"testing"
	"time"
)

func TestSignatureChecks(t *testing.T) {
	secret := []byte("whsec_test")
	body := []byte(`{"id":"evt_1","type":"payment.succeeded"}`)
	now := time.Unix(1_800_000_000, 0)
	h := Sign(secret, now, body)

	if err := Verify(secret, h, body, now.Add(time.Minute)); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	cases := map[string]struct {
		secret []byte
		header string
		body   []byte
		at     time.Time
		want   error
	}{
		"tampered body":  {secret, h, []byte(`{"id":"evt_1","type":"payment.succeeded","x":1}`), now, ErrBadSignature},
		"wrong secret":   {[]byte("other"), h, body, now, ErrBadSignature},
		"no header":      {secret, "", body, now, ErrBadSignature},
		"garbage header": {secret, "t=abc,v1=zz", body, now, ErrBadSignature},
		"replayed later": {secret, h, body, now.Add(10 * time.Minute), ErrStale},
		"from future":    {secret, h, body, now.Add(-10 * time.Minute), ErrStale},
	}
	for name, c := range cases {
		if err := Verify(c.secret, c.header, c.body, c.at); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", name, err, c.want)
		}
	}
	// During secret rotation the provider sends two signatures; either may match.
	rot := h + ",v1=" + "00" + Sign([]byte("new"), now, body)[len("t=1800000000,v1=")+2:]
	if err := Verify(secret, rot, body, now); err != nil {
		t.Fatalf("rotation header rejected: %v", err)
	}
}

func TestPrice(t *testing.T) {
	// 10 kWh * 45c + 100c fee, and 20 kWh * 45c + 100c fee.
	if got := Price([]float64{10, 20}); got != 450+100+900+100 {
		t.Fatalf("price %d", got)
	}
}
