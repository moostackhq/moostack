package console

import (
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/moostackhq/moostack/internal/auth"
)

const maxLoginBytes = 4 << 10

type loginPage struct {
	Problem     string
	SupportsPwd bool
	HasPassword bool
}

type setupPage struct {
	Problem string
}

func (c *Console) loginPageData(r *http.Request, problem string) (loginPage, error) {
	p := loginPage{Problem: problem}
	if c.auth != nil {
		p.SupportsPwd = true
		has, err := c.auth.HasPassword(r.Context())
		if err != nil {
			return loginPage{}, err
		}
		p.HasPassword = has
	}
	return p, nil
}

func (c *Console) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	data, err := c.loginPageData(r, "")
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), "reading console auth state", "err", err)
		}
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	render(w, http.StatusOK, "login.html", data)
}

func (c *Console) handleLogin(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxLoginBytes)
	if err := r.ParseForm(); err != nil {
		if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}
	if c.auth == nil {
		if !c.tokens.redeem(r.PostForm.Get("token")) {
			render(w, http.StatusUnauthorized, "login.html", loginPage{Problem: "The token wasn't accepted."})
			return
		}
		setSessionCookie(w, c.sessions.start(), int(sessionLife/time.Second))
		http.Redirect(w, r, "/console/", http.StatusSeeOther)
		return
	}

	if pwd := r.PostForm.Get("password"); pwd != "" {
		sessID, err := c.auth.LoginWithPassword(r.Context(), pwd)
		if err != nil {
			if errors.Is(err, auth.ErrInvalidCredentials) || errors.Is(err, auth.ErrPasswordNotSet) {
				data, derr := c.loginPageData(r, "The password wasn't accepted.")
				if derr != nil {
					http.Error(w, "Internal Server Error", http.StatusInternalServerError)
					return
				}
				render(w, http.StatusUnauthorized, "login.html", data)
				return
			}
			if r.Context().Err() == nil {
				slog.ErrorContext(r.Context(), "console password login", "err", err)
			}
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			return
		}
		auth.SetSessionCookie(w, sessID, int(auth.SessionLife/time.Second))
		http.Redirect(w, r, "/console/", http.StatusSeeOther)
		return
	}

	sessID, err := c.auth.LoginWithToken(r.Context(), r.PostForm.Get("token"))
	if err != nil {
		if errors.Is(err, auth.ErrInvalidToken) {
			data, derr := c.loginPageData(r, "The token wasn't accepted.")
			if derr != nil {
				http.Error(w, "Internal Server Error", http.StatusInternalServerError)
				return
			}
			render(w, http.StatusUnauthorized, "login.html", data)
			return
		}
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), "console token login", "err", err)
		}
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	auth.SetSessionCookie(w, sessID, int(auth.SessionLife/time.Second))
	http.Redirect(w, r, "/console/", http.StatusSeeOther)
}

func (c *Console) handleSetupPage(w http.ResponseWriter, r *http.Request) {
	if c.auth == nil {
		http.NotFound(w, r)
		return
	}
	has, err := c.auth.HasPassword(r.Context())
	if err != nil {
		if r.Context().Err() == nil {
			slog.ErrorContext(r.Context(), "reading console setup state", "err", err)
		}
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	if has {
		http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		return
	}
	render(w, http.StatusOK, "setup.html", setupPage{})
}

func (c *Console) handleSetup(w http.ResponseWriter, r *http.Request) {
	if c.auth == nil {
		http.NotFound(w, r)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxLoginBytes)
	if err := r.ParseForm(); err != nil {
		if _, tooLong := errors.AsType[*http.MaxBytesError](err); tooLong {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}
	token := r.PostForm.Get("token")
	password := r.PostForm.Get("password")
	confirm := r.PostForm.Get("confirm")
	if password != confirm {
		render(w, http.StatusBadRequest, "setup.html", setupPage{Problem: "The passwords do not match."})
		return
	}
	sessID, err := c.auth.SetupPassword(r.Context(), token, password)
	if err != nil {
		switch {
		case errors.Is(err, auth.ErrPasswordAlreadySet):
			http.Redirect(w, r, "/console/login", http.StatusSeeOther)
		case errors.Is(err, auth.ErrPasswordTooShort), errors.Is(err, auth.ErrPasswordTooLong):
			render(w, http.StatusBadRequest, "setup.html", setupPage{Problem: err.Error()})
		case errors.Is(err, auth.ErrInvalidToken):
			render(w, http.StatusUnauthorized, "setup.html", setupPage{Problem: "The token wasn't accepted."})
		default:
			if r.Context().Err() == nil {
				slog.ErrorContext(r.Context(), "console password setup", "err", err)
			}
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
		return
	}
	auth.SetSessionCookie(w, sessID, int(auth.SessionLife/time.Second))
	http.Redirect(w, r, "/console/", http.StatusSeeOther)
}

func (c *Console) handleLogout(w http.ResponseWriter, r *http.Request) {
	cookies := r.CookiesNamed(sessionCookie)
	for _, cookie := range cookies {
		if c.auth != nil {
			_ = c.auth.LogoutSession(r.Context(), cookie.Value)
		} else {
			c.sessions.end(cookie.Value)
		}
	}
	if len(cookies) > 0 {
		setSessionCookie(w, "", -1)
	}
	http.Redirect(w, r, "/console/login", http.StatusSeeOther)
}
