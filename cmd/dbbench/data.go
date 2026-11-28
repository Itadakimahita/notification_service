package main

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"notification-service/internal/domain"
)

// dataset describes a deterministic notification history: row i is always the same, so loaders
// for every database produce identical data and the benchmark can pick existing ids without a query.
type dataset struct {
	N     int
	Users int
	Days  int
	End   time.Time
	Seed  uint64
}

type chanState struct {
	Status string `json:"status"`
	Rank   int    `json:"rank"`
	Detail string `json:"detail"`
}

type row struct {
	ID         uuid.UUID
	Created    time.Time
	User       string
	Template   string
	Category   string
	Priority   string
	Channels   []string
	Data       map[string]string
	Status     string
	Rank       int
	ChanStatus map[string]chanState
	Inbox      bool
	Read       bool
	Title      string
	Body       string
}

var templates = []string{"order_shipped", "otp", "password_reset", "promo_weekly", "comment_reply", "payment_failed"}

func (d dataset) start() time.Time { return d.End.Add(-time.Duration(d.Days) * 24 * time.Hour) }

func (d dataset) rng(i int, salt uint64) *rand.Rand {
	return rand.New(rand.NewPCG(d.Seed^salt, uint64(i))) //nolint:gosec // deterministic synthetic data
}

// userName maps a Zipf rank to a user id; rank 0 is the heaviest user.
func userName(rank uint64) string { return fmt.Sprintf("user-%06d", rank) }

// zipfUser draws a user with a Zipf skew (s=1.1): a few users own a large share of all rows, like real inboxes.
func (d dataset) zipfUser(r *rand.Rand) string {
	return userName(rand.NewZipf(r, 1.1, 1, uint64(d.Users-1)).Uint64()) //nolint:gosec // Users is small and positive
}

// uuidV7At builds a UUIDv7 whose embedded timestamp is t, as the service's ids carry their creation time.
func uuidV7At(t time.Time, r *rand.Rand) uuid.UUID {
	var u uuid.UUID
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(t.UnixMilli())) //nolint:gosec // positive timestamp
	copy(u[:6], ms[2:])
	binary.BigEndian.PutUint64(u[8:], r.Uint64())
	binary.BigEndian.PutUint16(u[6:], uint16(r.Uint32())) //nolint:gosec // random bits, truncation intended
	u[6] = (u[6] & 0x0f) | 0x70
	u[8] = (u[8] & 0x3f) | 0x80
	return u
}

// row generates notification i; creation times increase with i across the dataset window.
func (d dataset) row(i int) row {
	r := d.rng(i, 0x9e3779b97f4a7c15)
	span := d.End.Sub(d.start())
	created := d.start().Add(time.Duration(float64(span) * float64(i) / float64(d.N))).Truncate(time.Millisecond)
	x := row{ID: uuidV7At(created, r), Created: created, User: d.zipfUser(r), Template: templates[r.IntN(len(templates))]}
	x.Category, x.Priority = "transactional", "high"
	if r.IntN(10) < 4 {
		x.Category, x.Priority = "marketing", "low"
	}
	x.Channels = []string{"push", "inapp"}
	if r.IntN(10) < 7 {
		x.Channels = append(x.Channels, "email")
	}
	if r.IntN(20) == 0 {
		x.Channels = append(x.Channels, "sms")
	}
	x.Data = map[string]string{
		"name": "Customer", "order_id": fmt.Sprintf("ord-%08x", r.Uint32()), "amount": fmt.Sprintf("%d KZT", 1000+r.IntN(90000)),
		"code": fmt.Sprintf("%06d", r.IntN(1_000_000)), "link": "https://example.com/o/" + fmt.Sprintf("%08x", r.Uint32()),
	}
	age := d.End.Sub(created)
	inFlight := i >= d.N-d.N/10
	x.ChanStatus = map[string]chanState{}
	for _, ch := range x.Channels {
		st := domain.StatusDelivered
		switch p := r.IntN(100); {
		case inFlight:
			st = domain.StatusQueued
		case p < 6:
			st = domain.StatusSent
		case p < 9:
			st = domain.StatusFailed
		}
		x.ChanStatus[ch] = chanState{Status: string(st), Rank: st.Rank()}
	}
	x.Status, x.Rank = string(domain.StatusDelivered), domain.StatusDelivered.Rank()
	switch p := r.IntN(100); {
	case inFlight:
		x.Status, x.Rank = string(domain.StatusQueued), domain.StatusQueued.Rank()
	case p < 6:
		x.Status, x.Rank = string(domain.StatusSent), domain.StatusSent.Rank()
	case p < 9:
		x.Status, x.Rank = string(domain.StatusFailed), domain.StatusFailed.Rank()
	}
	x.Inbox = true
	x.Read = age > 2*time.Hour && r.IntN(10) < 8
	x.Title = "Update on " + x.Template
	x.Body = fmt.Sprintf("Hello Customer, your order %s is on its way. Track it at %s", x.Data["order_id"], x.Data["link"])
	return x
}

// hotIndex picks a recent row from the in-flight newest 10%, where status events and reads concentrate.
func (d dataset) hotIndex(r *rand.Rand) int {
	hot := max(1, d.N/10)
	return d.N - 1 - r.IntN(hot)
}
