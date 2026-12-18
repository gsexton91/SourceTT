// manager/auth.go - Thin wrapper using the shared authentication package
package main

import (
	"database/sql"
	"net/http"

	"tag-publisher/shared"
)

// Type aliases to shared package types for backwards compatibility
type User = shared.User
type Session = shared.Session
type LoginRequest = shared.LoginRequest
type LoginResponse = shared.LoginResponse
type CreateUserRequest = shared.CreateUserRequest
type ChangePasswordRequest = shared.ChangePasswordRequest
type ChangeUsernameRequest = shared.ChangeUsernameRequest
type AuthService = shared.AuthService

// NewAuthService creates a new authentication service for the manager.
// The jwtSecret parameter is no longer used (kept for API compatibility during migration).
// Environment variables:
//   - USE_AUTH: Enable authentication (default: false)
//   - USE_LDAP: Enable hybrid LDAP/local authentication (default: false)
//   - LDAP_SERVER: LDAP server URL (e.g., "ldaps://ldap.example.com:636")
//   - LDAP_BASE_DN: LDAP base DN (e.g., "DC=example,DC=com")
func NewAuthService(getDB func() *sql.DB, jwtSecret string, ldapServer, ldapBaseDN string) *AuthService {
	return shared.NewAuthService(shared.AuthConfig{
		GetDB:      getDB,
		AppName:    "manager",
		UseAuth:    true, // Manager auth enabled by default
		LDAPServer: ldapServer,
		LDAPBaseDN: ldapBaseDN,
	})
}

// AuthMiddleware creates HTTP middleware for authentication
// Role hierarchy: superadmin > admin > viewer
func AuthMiddleware(authSvc *AuthService, requiredRole string) func(http.Handler) http.Handler {
	return shared.AuthMiddleware(authSvc, requiredRole)
}

// RegisterAuthRoutes adds authentication endpoints to the mux
func RegisterAuthRoutes(mux *http.ServeMux, authSvc *AuthService) {
	shared.RegisterAuthRoutes(mux, authSvc)
}
