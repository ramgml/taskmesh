package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// Server owns the HTTP listener and the graceful shutdown of the service.
type Server struct {
	// ListenAddr is the listen address.
	ListenAddr string
	// Handler serves the HTTP requests.
	Handler http.Handler
	// Logger receives lifecycle events.
	Logger *slog.Logger
	// ReadTimeout bounds reading a request.
	ReadTimeout time.Duration
	// WriteTimeout bounds writing a response.
	WriteTimeout time.Duration
	// IdleTimeout bounds keep-alive connections.
	IdleTimeout time.Duration
	// ShutdownTimeout bounds the graceful shutdown.
	ShutdownTimeout time.Duration

	listener net.Listener
	http     *http.Server
}

// Listen opens the listener. It MUST be called before Serve.
func (s *Server) Listen() error {
	listener, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return fmt.Errorf("app: listen on %s: %w", s.ListenAddr, err)
	}
	s.listener = listener
	s.http = &http.Server{
		Handler:      s.Handler,
		ReadTimeout:  s.ReadTimeout,
		WriteTimeout: s.WriteTimeout,
		IdleTimeout:  s.IdleTimeout,
	}
	return nil
}

// BoundAddr returns the address the server is listening on.
func (s *Server) BoundAddr() string {
	if s.listener == nil {
		return s.ListenAddr
	}
	return s.listener.Addr().String()
}

// Serve runs the HTTP server until the context is cancelled.
func (s *Server) Serve(ctx context.Context) error {
	if s.listener == nil {
		return errors.New("app: Listen must be called before Serve")
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.http.Serve(s.listener)
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("app: serve: %w", err)
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout())
	defer cancel()

	if err := s.http.Shutdown(shutdownCtx); err != nil {
		// The grace period expired: close the listener forcibly so that
		// in-flight transactions are not cut in the middle.
		_ = s.http.Close()
		return fmt.Errorf("app: shutdown: %w", err)
	}
	return nil
}

func (s *Server) shutdownTimeout() time.Duration {
	if s.ShutdownTimeout > 0 {
		return s.ShutdownTimeout
	}
	return 20 * time.Second
}
