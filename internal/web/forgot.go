// Self-service password recovery: a user requests a reset from the login
// page, receives a one-time token link by email and sets a new password.
// The configured admin account is explicitly out of scope — its password
// lives in configuration.
package web

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/szporwolik/WarnFlux/internal/i18n"
	"github.com/szporwolik/WarnFlux/internal/storage"
)

// forgotSendCooldown is the minimum wait between two successful reset
// emails for the same (account, client IP) pair. The key is the RESOLVED
// account, never what was typed: the form accepts both the username and
// the address of one account, and a request with the other identifier must
// not buy a second mail — the newer reset would also cancel the link the
// first request just mailed. A successful send must not reset the limiter,
// or a flood of correct requests would keep hammering the mailbox.
const forgotSendCooldown = 60 * time.Second

// SetPasswordResetMailer installs the delivery function for reset emails
// (to, subject, plain body). A nil mailer disables email delivery: the
// self-service flow then tells the user to contact an administrator.
func (s *Server) SetPasswordResetMailer(fn func(to, subject, text string) error) {
	s.resetMailer = fn
}

// forgotView is the /forgot page model.
type forgotView struct {
	Lang     string
	AppTitle string
	Name     string
	Header1  string
	Header2  string
	Tagline  string
	Version  string
	Commit   string
	RepoURL  string
	CSRF     string

	Error   string
	Note    string
	Message string

	Username string
	Email    string
}

// handleForgotPage renders the request form.
func (s *Server) handleForgotPage(w http.ResponseWriter, r *http.Request) {
	if s.sessions.currentSession(r) != nil {
		http.Redirect(w, r, "/dashboard", http.StatusSeeOther)
		return
	}
	csrf, err := newCSRFCookiePath(w, s.cfg.Auth.SecureCookie, "/")
	if err != nil {
		s.logger.Error("web: forgot csrf token generation failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.renderL(w, r, "forgot", forgotView{
		AppTitle: s.cfg.Title,
		Name:     s.displayName(),
		Header1:  s.displayHeader1(),
		Header2:  s.DisplayHeader2(),
		Tagline:  s.DisplayTagline(),
		Version:  s.version,
		Commit:   s.commit,
		RepoURL:  repoURL,
		CSRF:     csrf,
	})
}

// handleForgotSubmit validates the request and mails a reset link. The
// response is deliberately identical for unknown accounts (no username
// enumeration); only the configured admin account gets an explicit
// message: its password is defined in the configuration file.
func (s *Server) handleForgotSubmit(w http.ResponseWriter, r *http.Request) {
	if !parseAuthForm(w, r) {
		return
	}
	if err := validateRequestHost(r.Host); err != nil {
		http.Error(w, "invalid host header", http.StatusBadRequest)
		return
	}
	cookie, _ := r.Cookie(csrfCookie)
	if cookie == nil || !csrfOK(r.PostFormValue("csrf"), cookie.Value) {
		http.Error(w, "invalid csrf token", http.StatusForbidden)
		return
	}
	username := strings.ToLower(strings.TrimSpace(r.PostFormValue("username")))
	email := strings.TrimSpace(r.PostFormValue("email"))
	if len(username) > maxAuthUsernameBytes || len(email) > maxAuthEmailBytes {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	view := func(errMsg, noteMsg, okMsg string) {
		csrf, err := newCSRFCookiePath(w, s.cfg.Auth.SecureCookie, "/")
		if err != nil {
			s.logger.Error("web: forgot csrf token generation failed", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		s.renderL(w, r, "forgot", forgotView{
			AppTitle: s.cfg.Title,
			Name:     s.displayName(),
			Header1:  s.displayHeader1(),
			Header2:  s.DisplayHeader2(),
			Tagline:  s.DisplayTagline(),
			Version:  s.version,
			Commit:   s.commit,
			RepoURL:  repoURL,
			CSRF:     csrf,
			Error:    errMsg,
			Note:     noteMsg,
			Message:  okMsg,
			Username: username,
			Email:    email,
		})
	}

	// Rate limit: same exponential-lockout gate as the login form. The
	// client IP is normalized without the port and proxy headers count
	// only from configured trusted proxies.
	limiterKey := "forgot\x00" + username + "\x00" + s.clientIP(r)
	if wait := s.loginLimiter.retryIn(limiterKey); wait > 0 {
		s.logger.Warn("web: forgot throttled", "remote", r.RemoteAddr, "username", username)
		w.Header().Set("Retry-After", fmt.Sprintf("%d", int(wait.Seconds())+1))
		http.Error(w, "too many attempts, retry later", http.StatusTooManyRequests)
		return
	}

	lang := s.langFor(r)
	// The configured admin account is managed in configuration.
	if checkUsername(username, s.cfg.Auth.Username) {
		s.loginLimiter.record(limiterKey, false)
		view("", i18n.T(lang, "forgot.admin_pass"), "")
		return
	}

	u, err := s.users.GetUserByUsername(username)
	if err != nil && looksLikeEmail(username) {
		// The operator typed the address as the login (the same habit that
		// makes the login form accept it): resolve the account by address,
		// then the standing rule still applies — the typed address must be
		// the account's own.
		u, err = s.users.GetUserByEmail(username)
	}
	if err != nil || u.IsAdmin || strings.TrimSpace(u.Email) == "" ||
		!strings.EqualFold(strings.TrimSpace(u.Email), email) {
		s.loginLimiter.record(limiterKey, false)
		// The answer stays generic (no account enumeration), but the station
		// RECORDS what it refused: without this line a request that never
		// matched an account is invisible both in the log and in the audit
		// trail, and "my reset mail never came" has no answer anywhere.
		s.logger.Warn("web: password reset refused (no account with that username and e-mail)",
			"remote", r.RemoteAddr, "ip", s.clientIP(r), "username", logValue(username))
		s.audit(username, "password-reset-requested", "no-match "+logValue(email))
		view("", "", i18n.T(lang, "forgot.sent"))
		return
	}

	// The SEND is reserved before anything costly happens: one slot from the
	// concurrency gate (a slow mailer must not stack up work) and the atomic
	// cooldown reservation on the (account, IP) key — the account the request
	// was resolved to, not the identifier that was typed, so asking once by
	// username and once by e-mail is one and the same pair. Parallel requests
	// for the same account therefore serialise here — exactly one of them
	// creates a token and calls the mailer — instead of all passing a check
	// that is only recorded once the slower ones are already sending.
	if !s.loginLimiter.acquireReset() {
		s.logger.Warn("web: forgot sheds a concurrent reset", "remote", r.RemoteAddr, "username", u.Username)
		w.Header().Set("Retry-After", "5")
		http.Error(w, "too many attempts, retry later", http.StatusTooManyRequests)
		return
	}
	defer s.loginLimiter.releaseReset()
	sendKey := "forgot-account\x00" + strconv.FormatInt(u.ID, 10) + "\x00" + s.clientIP(r)
	if !s.loginLimiter.reserveCooldown(sendKey, forgotSendCooldown) {
		s.logger.Warn("web: forgot throttled (cooldown already taken)",
			"remote", r.RemoteAddr, "username", u.Username, "typed", logValue(username))
		wait := s.loginLimiter.retryIn(sendKey)
		w.Header().Set("Retry-After", fmt.Sprintf("%d", int(wait.Seconds())+1))
		http.Error(w, "too many attempts, retry later", http.StatusTooManyRequests)
		return
	}

	// The token is bound to the address that was verified above: should the
	// account move to another mailbox while this request is in flight, no
	// link is issued at all — the request described the previous one.
	token, err := s.users.CreatePasswordReset(u.ID, u.Email)
	if err != nil {
		if errors.Is(err, storage.ErrRecoveryEmailChanged) {
			s.logger.Warn("web: password reset refused (recovery address changed during the request)",
				"remote", r.RemoteAddr, "ip", s.clientIP(r), "username", logValue(username))
			s.audit(username, "password-reset-requested", "address-changed "+logValue(u.Email))
			view("", "", i18n.T(lang, "forgot.sent"))
			return
		}
		s.logger.Error("web: password reset token failed", "username", username, "error", err)
		s.loginLimiter.record(limiterKey, false)
		view("", "", i18n.T(lang, "forgot.sent"))
		return
	}

	// Canonical origin: reset links are built ONLY from the configured
	// public domain, never from the request Host — a spoofed Host header
	// must not redirect the victim to a foreign domain. Without the
	// canonical domain (or without a mailer) the flow stays offline:
	// recovery goes through an administrator on the machine. The same
	// applies while the offline-mode switch is on: no email leaves the
	// station.
	origin := s.resetOrigin()
	if origin == "" || s.resetMailer == nil || s.OfflineMode() {
		s.logger.Warn("web: password reset offline (web.domain not configured, no mailer, or offline mode)", "username", username)
		s.audit(username, "password-reset-requested", "offline")
		view("", i18n.T(lang, "forgot.offline"), "")
		return
	}

	link := origin + "/reset?token=" + url.QueryEscape(token)
	subject := s.displayName() + " — password reset"
	body := "A password reset was requested for the WarnFlux account \"" + u.Username + "\".\n\n" +
		"Open this link to set a new password (it expires in one hour):\n" + link + "\n\n" +
		"If you did not request this, ignore this message — your password stays unchanged.\n"
	if err := s.resetMailer(strings.TrimSpace(u.Email), subject, body); err != nil {
		s.logger.Warn("web: password reset email failed", "username", username, "error", err)
		s.loginLimiter.record(limiterKey, false)
		s.audit(username, "password-reset-requested", "send-failed "+logValue(err.Error()))
		view(i18n.T(lang, "forgot.mail_failed"), "", "")
		return
	}
	// The cooldown was reserved before the send and does not clear the key:
	// repeat sends for the same user+IP wait for it.
	s.logger.Info("web: password reset email sent", "username", u.Username)
	s.audit(u.Username, "password-reset-requested", "sent")
	view("", "", i18n.T(lang, "forgot.sent"))
}

// validateRequestHost rejects malformed Host headers on the recovery
// endpoints (userinfo, slashes, whitespace). It is input validation, not
// trust: reset links never use the request Host.
func validateRequestHost(host string) error {
	host = strings.TrimSpace(host)
	if host == "" {
		return errors.New("empty host")
	}
	if strings.ContainsAny(host, "@/\\\t\r\n ") {
		return errors.New("invalid characters in host")
	}
	return nil
}

// resetOrigin returns the canonical base URL for reset links: the
// configured public domain only. Empty when no canonical domain is
// configured (the flow stays offline).
func (s *Server) resetOrigin() string {
	scheme := "http"
	if s.cfg.Auth.SecureCookie {
		scheme = "https"
	}
	if d := strings.TrimSpace(s.DisplayDomain()); d != "" {
		return scheme + "://" + d + s.cfg.BasePath
	}
	return ""
}

// resetView is the /reset page model.
type resetView struct {
	Lang     string
	AppTitle string
	Name     string
	Header1  string
	Header2  string
	Tagline  string
	Version  string
	Commit   string
	RepoURL  string
	CSRF     string

	Token   string
	Error   string
	Expired bool
}

// handleResetPage renders the new-password form for a token link. An
// invalid token renders the expired state instead of the form.
func (s *Server) handleResetPage(w http.ResponseWriter, r *http.Request) {
	if err := validateRequestHost(r.Host); err != nil {
		http.Error(w, "invalid host header", http.StatusBadRequest)
		return
	}
	token := strings.TrimSpace(r.URL.Query().Get("token"))
	if len(token) > maxAuthTokenBytes {
		// A token never comes close to this: refuse before the lookup.
		token = ""
	}
	csrf, err := newCSRFCookiePath(w, s.cfg.Auth.SecureCookie, "/")
	if err != nil {
		s.logger.Error("web: reset csrf token generation failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	view := resetView{
		AppTitle: s.cfg.Title,
		Name:     s.displayName(),
		Header1:  s.displayHeader1(),
		Header2:  s.DisplayHeader2(),
		Tagline:  s.DisplayTagline(),
		Version:  s.version,
		Commit:   s.commit,
		RepoURL:  repoURL,
		CSRF:     csrf,
		Token:    token,
	}
	if token == "" {
		view.Expired = true
		view.Error = i18n.T(s.langFor(r), "reset.invalid")
	} else if err := s.users.PeekPasswordReset(token); errors.Is(err, storage.ErrPasswordResetInvalid) {
		view.Expired = true
		view.Error = i18n.T(s.langFor(r), "reset.invalid")
	}
	w.Header().Set("Cache-Control", "no-store")
	s.renderL(w, r, "reset", view)
}

// handleResetSubmit consumes the token and replaces the password.
func (s *Server) handleResetSubmit(w http.ResponseWriter, r *http.Request) {
	if !parseAuthForm(w, r) {
		return
	}
	if err := validateRequestHost(r.Host); err != nil {
		http.Error(w, "invalid host header", http.StatusBadRequest)
		return
	}
	cookie, _ := r.Cookie(csrfCookie)
	if cookie == nil || !csrfOK(r.PostFormValue("csrf"), cookie.Value) {
		http.Error(w, "invalid csrf token", http.StatusForbidden)
		return
	}
	token := strings.TrimSpace(r.PostFormValue("token"))
	password := r.PostFormValue("password")
	if len(token) > maxAuthTokenBytes || len(password) > maxAuthPasswordBytes {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	renderErr := func(msg string, expired bool) {
		csrf, err := newCSRFCookiePath(w, s.cfg.Auth.SecureCookie, "/")
		if err != nil {
			s.logger.Error("web: reset csrf token generation failed", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusUnprocessableEntity)
		s.renderL(w, r, "reset", resetView{
			AppTitle: s.cfg.Title,
			Name:     s.displayName(),
			Header1:  s.displayHeader1(),
			Header2:  s.DisplayHeader2(),
			Tagline:  s.DisplayTagline(),
			Version:  s.version,
			Commit:   s.commit,
			RepoURL:  repoURL,
			CSRF:     csrf,
			Token:    token,
			Error:    msg,
			Expired:  expired,
		})
	}

	if password == "" || len(password) < 8 || len(password) > 72 {
		renderErr("password must be 8-72 characters", false)
		return
	}

	// The SAME concurrency gate the login form uses guards this public
	// endpoint: hashing a password is expensive and the store's token check
	// is a cheap filter that many parallel submissions of one valid link all
	// pass (a single claim decides afterwards), so without the gate a token
	// holder bought as many simultaneous PBKDF2 computations as the client
	// cared to send. The excess is shed here, before the hash is computed
	// (reported P2).
	if !s.loginLimiter.acquireHash() {
		s.logger.Warn("web: reset hash gate full", "remote", r.RemoteAddr)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "too many attempts, retry later", http.StatusTooManyRequests)
		return
	}
	defer s.loginLimiter.releaseHash()

	// One atomic store call spends the token and stores the new password:
	// parallel submissions of the same link cannot all pass the check and
	// overwrite each other's password, and a failed password write cannot
	// burn a link that changed nothing (reported P2).
	userID, err := s.users.ResetPasswordWithToken(token, password)
	if errors.Is(err, storage.ErrPasswordResetInvalid) {
		renderErr("This link is invalid or has expired — request a new one.", true)
		return
	}
	if errors.Is(err, storage.ErrUserProtected) {
		renderErr("admin pass is defined in the configuration file", true)
		return
	}
	if err != nil {
		s.logger.Error("web: reset password failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	u, err := s.users.GetUser(userID)
	if err != nil {
		s.logger.Error("web: reset user lookup failed", "user", userID, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Recovering an account ends every live session of it (P1): the reset
	// link arrives by e-mail, so the browser that uses it is not the one
	// that may be holding a stolen session — leaving those sessions alive
	// handed the intruder continued access to an account the owner just
	// took back. The reset browser is cleared too, in case it carried one.
	s.sessions.clearSessionCookie(w)
	s.audit(u.Username, "password-reset", "")
	if n := s.sessions.revokeUser(userID); n > 0 {
		s.audit(u.Username, "sessions-revoked", fmt.Sprintf("user %s sessions=%d", u.Username, n))
	}
	http.Redirect(w, r, "/login?reset=1", http.StatusSeeOther)
}

// resetPasswordAlphabet avoids ambiguous characters (0/O, 1/l/I, ...).
const resetPasswordAlphabet = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ23456789"

// newRandomPassword returns a 16-character password drawn from a
// confusion-free alphabet.
func newRandomPassword() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	out := make([]byte, 16)
	for i, b := range raw {
		out[i] = resetPasswordAlphabet[int(b)%len(resetPasswordAlphabet)]
	}
	return string(out), nil
}
