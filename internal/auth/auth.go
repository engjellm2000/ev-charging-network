// Package auth handles login, server-side sessions, CSRF protection and
// roles.
//
// Design:
//   - Passwords are stored as bcrypt hashes.
//   - A session is a random 32-byte token in an HttpOnly cookie. The
//     database stores only its SHA-256, so reading the sessions table
//     doesn't let anyone log in.
//   - Each session has a CSRF token. The page reads it from /api/me and sends
//     it in X-CSRF-Token on every write. A form on another site can make
//     the browser send the cookie, but it can't read the token, so it
//     can't forge a write.
//   - Roles: "driver" sees and changes only their own trips and bookings;
//     "operator" can also inject faults, run the lab and see jobs and audit.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"
)

const (
	CookieName  = "evsession"
	CSRFHeader  = "X-CSRF-Token"
	SessionTTL  = 12 * time.Hour
	bcryptCost  = 12
	minPassword = 10
)

var (
	ErrBadLogin     = errors.New("email or password is incorrect")
	ErrUnauthorized = errors.New("log in to do this")
	ErrForbidden    = errors.New("you don't have access to this")
	ErrCSRF         = errors.New("missing or wrong CSRF token; reload the page")
	ErrWeakPassword = errors.New("password must be at least 10 characters")
)

type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
	Role  string `json:"role"`
	CSRF  string `json:"csrf_token,omitempty"`
}

func (u *User) IsOperator() bool { return u != nil && u.Role == "operator" }

// Actor is how the audit log names this user.
func (u *User) Actor() string { return "user:" + strconv.Itoa(u.ID) }

// RandomToken returns n random bytes, URL-safe base64 encoded.
func RandomToken(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err) // the OS random source failing is not recoverable
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

func hashToken(t string) []byte {
	h := sha256.Sum256([]byte(t))
	return h[:]
}

// HashPassword returns a bcrypt hash.
func HashPassword(pw string) (string, error) {
	if len(pw) < minPassword {
		return "", ErrWeakPassword
	}
	h, err := bcrypt.GenerateFromPassword([]byte(pw), bcryptCost)
	return string(h), err
}

// A fixed hash to compare against when the email doesn't exist, so a
// wrong email takes as long as a wrong password and response time doesn't
// reveal which emails have accounts.
var dummyHash, _ = bcrypt.GenerateFromPassword([]byte("not-a-real-password"), bcryptCost)

type Store struct{ DB *pgxpool.Pool }

// SetPassword sets a user's password.
func (s *Store) SetPassword(ctx context.Context, userID int, pw string) error {
	h, err := HashPassword(pw)
	if err != nil {
		return err
	}
	_, err = s.DB.Exec(ctx, `UPDATE drivers SET password_hash = $2 WHERE id = $1`, userID, h)
	return err
}

// Login checks the password and creates a session. It returns the
// session token for the cookie.
func (s *Store) Login(ctx context.Context, email, password string) (*User, string, error) {
	u := &User{}
	var hash *string
	err := s.DB.QueryRow(ctx, `SELECT id, name, email, role, password_hash FROM drivers WHERE lower(email) = lower($1)`,
		strings.TrimSpace(email)).Scan(&u.ID, &u.Name, &u.Email, &u.Role, &hash)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && hash == nil) {
		_ = bcrypt.CompareHashAndPassword(dummyHash, []byte(password))
		return nil, "", ErrBadLogin
	}
	if err != nil {
		return nil, "", err
	}
	if bcrypt.CompareHashAndPassword([]byte(*hash), []byte(password)) != nil {
		return nil, "", ErrBadLogin
	}
	token, csrf, err := s.CreateSession(ctx, u.ID)
	if err != nil {
		return nil, "", err
	}
	u.CSRF = csrf
	return u, token, nil
}

// CreateSession starts a session for a user who has already proven who
// they are. It returns the cookie token and the CSRF token.
func (s *Store) CreateSession(ctx context.Context, userID int) (token, csrf string, err error) {
	token, csrf = RandomToken(32), RandomToken(24)
	_, err = s.DB.Exec(ctx, `INSERT INTO sessions (token_hash, driver_id, csrf_token, expires_at) VALUES ($1, $2, $3, $4)`,
		hashToken(token), userID, csrf, time.Now().Add(SessionTTL))
	return token, csrf, err
}

// Lookup returns the user for a session token, or nil if it is unknown or
// expired.
func (s *Store) Lookup(ctx context.Context, token string) (*User, error) {
	if token == "" {
		return nil, nil
	}
	u := &User{}
	err := s.DB.QueryRow(ctx, `
		SELECT d.id, d.name, d.email, d.role, s.csrf_token
		FROM sessions s JOIN drivers d ON d.id = s.driver_id
		WHERE s.token_hash = $1 AND s.expires_at > now()`, hashToken(token)).
		Scan(&u.ID, &u.Name, &u.Email, &u.Role, &u.CSRF)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return u, err
}

// Logout deletes the session.
func (s *Store) Logout(ctx context.Context, token string) error {
	_, err := s.DB.Exec(ctx, `DELETE FROM sessions WHERE token_hash = $1`, hashToken(token))
	return err
}

// PruneExpired deletes expired sessions.
func (s *Store) PruneExpired(ctx context.Context) (int64, error) {
	tag, err := s.DB.Exec(ctx, `DELETE FROM sessions WHERE expires_at < now()`)
	return tag.RowsAffected(), err
}

// ---- HTTP -----------------------------------------------------------------

type ctxKey struct{}

// FromContext returns the logged-in user, or nil.
func FromContext(ctx context.Context) *User {
	u, _ := ctx.Value(ctxKey{}).(*User)
	return u
}

// WithUser returns ctx carrying u (used by the middleware and by tests).
func WithUser(ctx context.Context, u *User) context.Context {
	return context.WithValue(ctx, ctxKey{}, u)
}

// SetCookie writes the session cookie. secure should be true behind HTTPS.
func SetCookie(w http.ResponseWriter, token string, secure bool) {
	http.SetCookie(w, &http.Cookie{
		Name: CookieName, Value: token, Path: "/", HttpOnly: true, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: int(SessionTTL.Seconds()),
	})
}

func ClearCookie(w http.ResponseWriter, secure bool) {
	http.SetCookie(w, &http.Cookie{Name: CookieName, Value: "", Path: "/", HttpOnly: true, Secure: secure,
		SameSite: http.SameSiteLaxMode, MaxAge: -1})
}

// Middleware loads the user from the session cookie (if any), and for
// writes by a logged-in user checks the CSRF token.
func (s *Store) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie(CookieName)
		if err == nil {
			u, err := s.Lookup(r.Context(), c.Value)
			if err != nil {
				http.Error(w, "session lookup failed", http.StatusInternalServerError)
				return
			}
			if u != nil {
				if !safeMethod(r.Method) && !CheckCSRF(r, u) {
					writeErr(w, http.StatusForbidden, ErrCSRF)
					return
				}
				r = r.WithContext(WithUser(r.Context(), u))
			}
		}
		next.ServeHTTP(w, r)
	})
}

func safeMethod(m string) bool {
	return m == http.MethodGet || m == http.MethodHead || m == http.MethodOptions
}

// CheckCSRF compares the header with the session's token in constant time.
func CheckCSRF(r *http.Request, u *User) bool {
	got := r.Header.Get(CSRFHeader)
	return got != "" && subtle.ConstantTimeCompare([]byte(got), []byte(u.CSRF)) == 1
}

func writeErr(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

// RequireUser rejects anonymous requests with 401.
func RequireUser(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if FromContext(r.Context()) == nil {
			writeErr(w, http.StatusUnauthorized, ErrUnauthorized)
			return
		}
		h(w, r)
	}
}

// RequireOperator rejects non-operators: 401 if anonymous, 403 otherwise.
func RequireOperator(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		u := FromContext(r.Context())
		if u == nil {
			writeErr(w, http.StatusUnauthorized, ErrUnauthorized)
			return
		}
		if !u.IsOperator() {
			writeErr(w, http.StatusForbidden, ErrForbidden)
			return
		}
		h(w, r)
	}
}
