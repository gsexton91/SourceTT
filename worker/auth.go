// worker/auth.go - Thin wrapper using the shared authentication package
package main

import (
	"database/sql"
	"net/http"

	"tag-publisher/shared"
)

// Type aliases to shared package types for backwards compatibility
type WorkerUser = shared.User
type WorkerLoginRequest = shared.LoginRequest
type WorkerLoginResponse = shared.LoginResponse
type WorkerCreateUserRequest = shared.CreateUserRequest
type WorkerChangePasswordRequest = shared.ChangePasswordRequest
type WorkerChangeUsernameRequest = shared.ChangeUsernameRequest
type WorkerAuthService = shared.AuthService

// NewWorkerAuthService creates a new authentication service for the standalone worker.
// Environment variables:
//   - USE_AUTH: Enable authentication (default: false)
//   - USE_LDAP: Enable hybrid LDAP/local authentication (default: false)
//   - LDAP_SERVER: LDAP server URL (e.g., "ldaps://ldap.example.com:636")
//   - LDAP_BASE_DN: LDAP base DN (e.g., "DC=example,DC=com")
func NewWorkerAuthService(getDB func() *sql.DB) *WorkerAuthService {
	return shared.NewAuthService(shared.AuthConfig{
		GetDB:   getDB,
		AppName: "worker",
		// UseAuth defaults to env var USE_AUTH (false if not set)
	})
}

// WorkerAuthMiddleware creates HTTP middleware for authentication
// Role hierarchy: superadmin > admin > viewer
func WorkerAuthMiddleware(authSvc *WorkerAuthService, requiredRole string) func(http.Handler) http.Handler {
	return shared.AuthMiddleware(authSvc, requiredRole)
}

// RegisterWorkerAuthRoutes registers authentication routes for the standalone worker
func RegisterWorkerAuthRoutes(mux *http.ServeMux, authSvc *WorkerAuthService) {
	shared.RegisterAuthRoutes(mux, authSvc)
}
