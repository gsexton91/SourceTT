// Package shared contains the unified authentication system for Tag Publisher
package shared

import (
	"crypto/rand"
	"crypto/tls"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-ldap/ldap/v3"
	"golang.org/x/crypto/bcrypt"
)

// ────────────────────────────────────────────────────────────────────────────────
// Types
// ────────────────────────────────────────────────────────────────────────────────

// User represents an authenticated user (local or LDAP)
type User struct {
	ID           int64  `json:"id"`
	Username     string `json:"username"`
	PasswordHash string `json:"-"`
	Role         string `json:"role"`     // "superadmin", "admin", "viewer"
	AuthType     string `json:"authType"` // "local", "ldap"
	CreatedAt    int64  `json:"createdAt"`
	UpdatedAt    int64  `json:"updatedAt"`
}

// Session represents an active user session
type Session struct {
	ID        string `json:"id"`
	UserID    int64  `json:"userId"`
	ExpiresAt int64  `json:"expiresAt"`
	CreatedAt int64  `json:"createdAt"`
}

// LoginRequest for user authentication
type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// LoginResponse after successful authentication
type LoginResponse struct {
	Token     string `json:"token"`
	ExpiresAt int64  `json:"expiresAt"`
	User      *User  `json:"user"`
}

// CreateUserRequest for creating new users
type CreateUserRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Role     string `json:"role"`
}

// ChangePasswordRequest for changing passwords
type ChangePasswordRequest struct {
	UserID      int64  `json:"userId"`
	NewPassword string `json:"newPassword"`
}

// ChangeUsernameRequest for changing usernames
type ChangeUsernameRequest struct {
	UserID      int64  `json:"userId"`
	NewUsername string `json:"newUsername"`
}

type cachedSession struct {
	user      *User
	expiresAt int64
}

// ────────────────────────────────────────────────────────────────────────────────
// AuthService
// ────────────────────────────────────────────────────────────────────────────────

// AuthService handles authentication and authorization for both manager and worker
type AuthService struct {
	getDB        func() *sql.DB
	enabled      bool
	ldapEnabled  bool
	ldapServer   string
	ldapBaseDN   string
	sessionTTL   time.Duration
	cacheMu      sync.RWMutex
	sessionCache map[string]cachedSession
	appName      string // "manager" or "worker" for logging
}

// AuthConfig contains configuration options for AuthService
type AuthConfig struct {
	GetDB      func() *sql.DB
	AppName    string // "manager" or "worker"
	UseAuth    bool   // Override for USE_AUTH env var (optional)
	UseLDAP    bool   // Override for USE_LDAP env var (optional)
	LDAPServer string // Override for LDAP_SERVER env var (optional)
	LDAPBaseDN string // Override for LDAP_BASE_DN env var (optional)
}

// NewAuthService creates a new authentication service
// Environment variables (can be overridden via AuthConfig):
//   - USE_AUTH: Enable authentication (default: false for worker, true for manager)
//   - USE_LDAP: Enable hybrid LDAP/local authentication (default: false)
//   - LDAP_SERVER: LDAP server URL (e.g., "ldaps://ldap.example.com:636")
//   - LDAP_BASE_DN: LDAP base DN (e.g., "DC=example,DC=com")
func NewAuthService(cfg AuthConfig) *AuthService {
	useAuth := envBool("USE_AUTH", cfg.UseAuth)
	useLDAP := envBool("USE_LDAP", cfg.UseLDAP)
	ldapServer := envString("LDAP_SERVER", cfg.LDAPServer)
	ldapBaseDN := envString("LDAP_BASE_DN", cfg.LDAPBaseDN)

	// LDAP requires USE_LDAP=true AND server configured
	ldapEnabled := useLDAP && ldapServer != ""

	as := &AuthService{
		getDB:        cfg.GetDB,
		enabled:      useAuth,
		ldapEnabled:  ldapEnabled,
		ldapServer:   ldapServer,
		ldapBaseDN:   ldapBaseDN,
		sessionTTL:   24 * time.Hour,
		sessionCache: make(map[string]cachedSession),
		appName:      cfg.AppName,
	}

	if useAuth {
		as.ensureDefaultAdmin()
		if ldapEnabled {
			log.Printf("[%s] [Auth] Authentication ENABLED with LDAP hybrid mode (server: %s)", as.appName, ldapServer)
		} else {
			log.Printf("[%s] [Auth] Authentication ENABLED (local only)", as.appName)
		}
	} else {
		log.Printf("[%s] [Auth] Authentication DISABLED (set USE_AUTH=true to enable)", as.appName)
	}

	return as
}

// IsEnabled returns whether authentication is enabled
func (as *AuthService) IsEnabled() bool {
	return as.enabled
}

// IsLDAPEnabled returns whether LDAP is enabled
func (as *AuthService) IsLDAPEnabled() bool {
	return as.ldapEnabled
}

// ────────────────────────────────────────────────────────────────────────────────
// Initialization
// ────────────────────────────────────────────────────────────────────────────────

func (as *AuthService) ensureDefaultAdmin() {
	var superadminCount int
	as.getDB().QueryRow(`SELECT COUNT(*) FROM users WHERE role = 'superadmin'`).Scan(&superadminCount)
	if superadminCount == 0 {
		var firstUserID int64
		var firstUsername string
		err := as.getDB().QueryRow(`SELECT id, username FROM users ORDER BY created_at ASC, id ASC LIMIT 1`).Scan(&firstUserID, &firstUsername)
		now := time.Now().UnixMilli()
		switch {
		case err == nil:
			as.getDB().Exec(`UPDATE users SET role = 'superadmin', updated_at = ? WHERE id = ?`, now, firstUserID)
			log.Printf("[%s] [Auth] Promoted original user '%s' (ID %d) to superadmin", as.appName, firstUsername, firstUserID)
		case errors.Is(err, sql.ErrNoRows):
			hash, _ := bcrypt.GenerateFromPassword([]byte("admin"), bcrypt.DefaultCost)
			as.getDB().Exec(`
				INSERT INTO users (username, password_hash, role, auth_type, created_at, updated_at)
				VALUES ('admin', ?, 'superadmin', 'local', ?, ?)
			`, string(hash), now, now)
			log.Printf("[%s] [Auth] Created default admin user (username: admin, password: admin)", as.appName)
			log.Printf("[%s] [Auth] WARNING: Change the default admin password immediately!", as.appName)
		default:
			log.Printf("[%s] [Auth] ERROR: failed checking first user for superadmin promotion: %v", as.appName, err)
		}
	}

	// Handle reset_auth environment variable
	if isResetAuthEnabled() {
		as.resetAdminPassword()
	}
}

func (as *AuthService) resetAdminPassword() {
	randomPassword := generateRandomPassword(24)
	hash, err := bcrypt.GenerateFromPassword([]byte(randomPassword), bcrypt.DefaultCost)
	if err != nil {
		log.Printf("[%s] [Auth] ERROR: failed to generate reset password hash: %v", as.appName, err)
		return
	}

	now := time.Now().UnixMilli()
	result, err := as.getDB().Exec(`UPDATE users SET password_hash = ?, role = 'superadmin', auth_type = 'local', updated_at = ? WHERE username = 'admin'`, string(hash), now)
	if err != nil {
		log.Printf("[%s] [Auth] ERROR: failed to reset admin password: %v", as.appName, err)
		return
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		_, err = as.getDB().Exec(`
			INSERT INTO users (username, password_hash, role, auth_type, created_at, updated_at)
			VALUES ('admin', ?, 'superadmin', 'local', ?, ?)
		`, string(hash), now, now)
		if err != nil {
			log.Printf("[%s] [Auth] ERROR: failed to create admin during reset_auth flow: %v", as.appName, err)
			return
		}
	}

	// Invalidate all sessions
	as.getDB().Exec(`DELETE FROM sessions`)
	as.cacheMu.Lock()
	as.sessionCache = make(map[string]cachedSession)
	as.cacheMu.Unlock()

	log.Printf("[%s] [Auth] WARNING: reset_auth enabled: admin password reset to one-time startup value: %s", as.appName, randomPassword)
}

// ────────────────────────────────────────────────────────────────────────────────
// Authentication
// ────────────────────────────────────────────────────────────────────────────────

// Authenticate validates credentials and returns a session token.
// When LDAP is enabled, it uses hybrid authentication:
//   - "DOMAIN\username" or "user@domain.com" format → try LDAP first, fall back to local
//   - "username" format → local bcrypt only
func (as *AuthService) Authenticate(req *LoginRequest) (*LoginResponse, error) {
	if !as.enabled {
		return nil, errors.New("authentication is disabled")
	}

	var user *User
	var err error

	if as.ldapEnabled && isLDAPUsername(req.Username) {
		// Hybrid mode: LDAP-style username detected, try LDAP first
		user, err = as.authenticateLDAP(req.Username, req.Password)
		if err != nil {
			// Fall back to local auth
			user, err = as.authenticateLocal(req.Username, req.Password)
		}
	} else {
		// Local-only mode or non-LDAP username format
		user, err = as.authenticateLocal(req.Username, req.Password)
	}

	if err != nil {
		return nil, err
	}

	// Create session
	sessionID := generateSessionID()
	expiresAt := time.Now().Add(as.sessionTTL).UnixMilli()
	now := time.Now().UnixMilli()

	_, err = as.getDB().Exec(`
		INSERT INTO sessions (id, user_id, expires_at, created_at)
		VALUES (?, ?, ?, ?)
	`, sessionID, user.ID, expiresAt, now)
	if err != nil {
		return nil, err
	}

	as.cacheMu.Lock()
	as.sessionCache[sessionID] = cachedSession{
		user:      user,
		expiresAt: expiresAt,
	}
	as.cacheMu.Unlock()

	log.Printf("[%s] [Auth] User '%s' logged in successfully (auth_type: %s)", as.appName, user.Username, user.AuthType)

	return &LoginResponse{
		Token:     sessionID,
		ExpiresAt: expiresAt,
		User:      user,
	}, nil
}

func (as *AuthService) authenticateLocal(username, password string) (*User, error) {
	// Normalize username - strip domain prefix/suffix for local lookup
	normalizedUsername := normalizeUsername(username)

	var user User
	err := as.getDB().QueryRow(`
		SELECT id, username, password_hash, role, auth_type, created_at, updated_at
		FROM users WHERE username = ? AND auth_type = 'local'
	`, normalizedUsername).Scan(&user.ID, &user.Username, &user.PasswordHash, &user.Role, &user.AuthType, &user.CreatedAt, &user.UpdatedAt)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("invalid username or password")
		}
		return nil, err
	}

	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return nil, errors.New("invalid username or password")
	}

	return &user, nil
}

func (as *AuthService) authenticateLDAP(username, password string) (*User, error) {
	if !as.ldapEnabled {
		return nil, errors.New("LDAP not configured")
	}

	// Determine if we need TLS based on URL scheme
	useTLS := strings.HasPrefix(as.ldapServer, "ldaps://")
	serverAddr := strings.TrimPrefix(strings.TrimPrefix(as.ldapServer, "ldaps://"), "ldap://")

	// Connect to LDAP server
	var conn *ldap.Conn
	var err error

	if useTLS {
		conn, err = ldap.DialTLS("tcp", serverAddr, &tls.Config{InsecureSkipVerify: true})
	} else {
		conn, err = ldap.Dial("tcp", serverAddr)
	}
	if err != nil {
		log.Printf("[%s] [Auth] LDAP dial error: %v", as.appName, err)
		return nil, errors.New("LDAP server connection failed")
	}
	defer conn.Close()

	// Build user DN for authentication
	userDN := as.buildLDAPUserDN(username)

	// Attempt to bind with user credentials
	err = conn.Bind(userDN, password)
	if err != nil {
		log.Printf("[%s] [Auth] LDAP bind failed for %s: %v", as.appName, username, err)
		return nil, errors.New("invalid username or password")
	}

	// Extract the short username for DB storage
	shortUsername := normalizeUsername(username)

	// Successfully authenticated - check if user exists in local DB or create
	var user User
	err = as.getDB().QueryRow(`
		SELECT id, username, role, auth_type, created_at, updated_at
		FROM users WHERE username = ? AND auth_type = 'ldap'
	`, shortUsername).Scan(&user.ID, &user.Username, &user.Role, &user.AuthType, &user.CreatedAt, &user.UpdatedAt)

	if errors.Is(err, sql.ErrNoRows) {
		// Auto-provision LDAP user with default 'viewer' role
		now := time.Now().UnixMilli()
		result, err := as.getDB().Exec(`
			INSERT INTO users (username, password_hash, role, auth_type, created_at, updated_at)
			VALUES (?, '', 'viewer', 'ldap', ?, ?)
		`, shortUsername, now, now)
		if err != nil {
			return nil, err
		}
		id, _ := result.LastInsertId()
		user = User{
			ID:        id,
			Username:  shortUsername,
			Role:      "viewer",
			AuthType:  "ldap",
			CreatedAt: now,
			UpdatedAt: now,
		}
		log.Printf("[%s] [Auth] Auto-provisioned LDAP user: %s (role: viewer)", as.appName, shortUsername)
	} else if err != nil {
		return nil, err
	}

	log.Printf("[%s] [Auth] LDAP authentication successful for user: %s", as.appName, shortUsername)
	return &user, nil
}

func (as *AuthService) buildLDAPUserDN(username string) string {
	// If already in a full format, use as-is
	if strings.Contains(username, "@") || strings.Contains(username, ",") {
		return username
	}

	// Handle DOMAIN\username format
	if strings.Contains(username, "\\") {
		parts := strings.SplitN(username, "\\", 2)
		if len(parts) == 2 {
			domain := as.extractDomainFromBaseDN()
			if domain != "" {
				return fmt.Sprintf("%s@%s", parts[1], domain)
			}
			return parts[1] // Just the username part
		}
	}

	// Try UPN format (user@domain extracted from base DN)
	domain := as.extractDomainFromBaseDN()
	if domain != "" {
		return fmt.Sprintf("%s@%s", username, domain)
	}

	// Fall back to simple bind DN
	return fmt.Sprintf("CN=%s,%s", username, as.ldapBaseDN)
}

func (as *AuthService) extractDomainFromBaseDN() string {
	// Convert DC=example,DC=com to example.com
	parts := strings.Split(as.ldapBaseDN, ",")
	var domainParts []string
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(strings.ToUpper(part), "DC=") {
			domainParts = append(domainParts, strings.TrimPrefix(strings.TrimPrefix(part, "DC="), "dc="))
		}
	}
	return strings.Join(domainParts, ".")
}

// ────────────────────────────────────────────────────────────────────────────────
// Session Management
// ────────────────────────────────────────────────────────────────────────────────

// ValidateSession checks if a session token is valid
func (as *AuthService) ValidateSession(token string) (*User, error) {
	if !as.enabled {
		return nil, errors.New("authentication is disabled")
	}

	now := time.Now().UnixMilli()

	// Check cache first
	as.cacheMu.RLock()
	cached, hit := as.sessionCache[token]
	as.cacheMu.RUnlock()

	if hit {
		if now > cached.expiresAt {
			as.Logout(token)
			return nil, errors.New("session expired")
		}
		return cached.user, nil
	}

	// Cache miss - check database
	var session struct {
		ID        string
		UserID    int64
		ExpiresAt int64
	}
	var user User

	err := as.getDB().QueryRow(`
		SELECT s.id, s.user_id, s.expires_at,
		       u.id, u.username, u.role, u.auth_type, u.created_at, u.updated_at
		FROM sessions s
		JOIN users u ON s.user_id = u.id
		WHERE s.id = ?
	`, token).Scan(
		&session.ID, &session.UserID, &session.ExpiresAt,
		&user.ID, &user.Username, &user.Role, &user.AuthType, &user.CreatedAt, &user.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("invalid session")
		}
		return nil, err
	}

	if now > session.ExpiresAt {
		as.Logout(token)
		return nil, errors.New("session expired")
	}

	// Populate cache
	as.cacheMu.Lock()
	as.sessionCache[token] = cachedSession{
		user:      &user,
		expiresAt: session.ExpiresAt,
	}
	as.cacheMu.Unlock()

	return &user, nil
}

// Logout invalidates a session
func (as *AuthService) Logout(token string) error {
	as.cacheMu.Lock()
	delete(as.sessionCache, token)
	as.cacheMu.Unlock()

	_, err := as.getDB().Exec(`DELETE FROM sessions WHERE id = ?`, token)
	return err
}

// ────────────────────────────────────────────────────────────────────────────────
// User Management (superadmin only)
// ────────────────────────────────────────────────────────────────────────────────

// ListUsers returns all users (requires superadmin)
func (as *AuthService) ListUsers() ([]*User, error) {
	rows, err := as.getDB().Query(`
		SELECT id, username, role, auth_type, created_at, updated_at
		FROM users ORDER BY username
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []*User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Username, &u.Role, &u.AuthType, &u.CreatedAt, &u.UpdatedAt); err != nil {
			continue
		}
		users = append(users, &u)
	}
	return users, nil
}

// CreateUser creates a new local user (requires superadmin)
func (as *AuthService) CreateUser(req *CreateUserRequest, requesterRole string) (*User, error) {
	// Role validation
	if req.Role != "superadmin" && req.Role != "admin" && req.Role != "viewer" {
		return nil, errors.New("invalid role: must be superadmin, admin, or viewer")
	}

	// Only superadmin can create users
	if requesterRole != "superadmin" {
		return nil, errors.New("insufficient permissions to create users")
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	result, err := as.getDB().Exec(`
		INSERT INTO users (username, password_hash, role, auth_type, created_at, updated_at)
		VALUES (?, ?, ?, 'local', ?, ?)
	`, req.Username, string(hash), req.Role, now, now)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint") {
			return nil, errors.New("username already exists")
		}
		return nil, err
	}

	id, _ := result.LastInsertId()
	log.Printf("[%s] [Auth] User '%s' created with role '%s'", as.appName, req.Username, req.Role)

	return &User{
		ID:        id,
		Username:  req.Username,
		Role:      req.Role,
		AuthType:  "local",
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

// DeleteUser deletes a user (requires superadmin)
func (as *AuthService) DeleteUser(userID int64, requesterRole string, requesterID int64) error {
	// Prevent self-deletion
	if userID == requesterID {
		return errors.New("cannot delete your own account")
	}

	// Only superadmin can delete users
	if requesterRole != "superadmin" {
		return errors.New("insufficient permissions to delete users")
	}

	// Get target user info
	var targetRole string
	err := as.getDB().QueryRow(`SELECT role FROM users WHERE id = ?`, userID).Scan(&targetRole)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("user not found")
	}
	if err != nil {
		return err
	}

	// Prevent deleting the last superadmin
	if targetRole == "superadmin" {
		var superadminCount int
		as.getDB().QueryRow(`SELECT COUNT(*) FROM users WHERE role = 'superadmin'`).Scan(&superadminCount)
		if superadminCount <= 1 {
			return errors.New("cannot delete the last superadmin")
		}
	}

	// Delete sessions first
	as.getDB().Exec(`DELETE FROM sessions WHERE user_id = ?`, userID)

	// Delete user
	result, err := as.getDB().Exec(`DELETE FROM users WHERE id = ?`, userID)
	if err != nil {
		return err
	}

	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("user not found")
	}

	// Clear from cache
	as.cacheMu.Lock()
	for token, cached := range as.sessionCache {
		if cached.user.ID == userID {
			delete(as.sessionCache, token)
		}
	}
	as.cacheMu.Unlock()

	log.Printf("[%s] [Auth] User ID %d deleted", as.appName, userID)
	return nil
}

// ChangePassword changes a user's password
func (as *AuthService) ChangePassword(userID int64, newPassword string, requesterRole string, requesterID int64) error {
	// Get target user info
	var targetRole, targetAuthType string
	err := as.getDB().QueryRow(`SELECT role, auth_type FROM users WHERE id = ?`, userID).Scan(&targetRole, &targetAuthType)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("user not found")
	}
	if err != nil {
		return err
	}

	// LDAP users can't change password through this system
	if targetAuthType != "local" {
		return errors.New("password changes are only supported for local users")
	}

	// Users can change their own password.
	// Only superadmin can change another user's password.
	if requesterID != userID && requesterRole != "superadmin" {
		return errors.New("only superadmin can change other users' passwords")
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(newPassword), bcrypt.DefaultCost)
	if err != nil {
		return err
	}

	now := time.Now().UnixMilli()
	_, err = as.getDB().Exec(`UPDATE users SET password_hash = ?, updated_at = ? WHERE id = ?`, string(hash), now, userID)
	if err != nil {
		return err
	}

	// Invalidate all sessions for this user
	as.getDB().Exec(`DELETE FROM sessions WHERE user_id = ?`, userID)
	as.cacheMu.Lock()
	for token, cached := range as.sessionCache {
		if cached.user.ID == userID {
			delete(as.sessionCache, token)
		}
	}
	as.cacheMu.Unlock()

	log.Printf("[%s] [Auth] Password changed for user ID %d", as.appName, userID)
	return nil
}

// ChangeUsername changes a user's username
func (as *AuthService) ChangeUsername(userID int64, newUsername string, requesterRole string, requesterID int64) error {
	newUsername = strings.TrimSpace(newUsername)
	if newUsername == "" {
		return errors.New("username cannot be empty")
	}

	// Users can change their own username.
	// Only superadmin can change another user's username.
	if requesterID != userID && requesterRole != "superadmin" {
		return errors.New("only superadmin can change other users' usernames")
	}

	now := time.Now().UnixMilli()
	result, err := as.getDB().Exec(`UPDATE users SET username = ?, updated_at = ? WHERE id = ?`, newUsername, now, userID)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint") {
			return errors.New("username already exists")
		}
		return err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("user not found")
	}

	// Invalidate all sessions for renamed user so UI re-authenticates with fresh identity.
	as.getDB().Exec(`DELETE FROM sessions WHERE user_id = ?`, userID)
	as.cacheMu.Lock()
	for token, cached := range as.sessionCache {
		if cached.user.ID == userID {
			delete(as.sessionCache, token)
		}
	}
	as.cacheMu.Unlock()

	log.Printf("[%s] [Auth] Username changed for user ID %d", as.appName, userID)
	return nil
}

// ChangeRole changes a user's role (superadmin only)
func (as *AuthService) ChangeRole(userID int64, newRole string, requesterRole string, requesterID int64) error {
	if newRole != "superadmin" && newRole != "admin" && newRole != "viewer" {
		return errors.New("invalid role: must be superadmin, admin, or viewer")
	}

	if requesterRole != "superadmin" {
		return errors.New("only superadmin can change user roles")
	}

	// Prevent demoting self from superadmin
	if requesterID == userID && newRole != "superadmin" {
		var superadminCount int
		as.getDB().QueryRow(`SELECT COUNT(*) FROM users WHERE role = 'superadmin'`).Scan(&superadminCount)
		if superadminCount <= 1 {
			return errors.New("cannot demote the last superadmin")
		}
	}

	now := time.Now().UnixMilli()
	result, err := as.getDB().Exec(`UPDATE users SET role = ?, updated_at = ? WHERE id = ?`, newRole, now, userID)
	if err != nil {
		return err
	}
	affected, _ := result.RowsAffected()
	if affected == 0 {
		return errors.New("user not found")
	}

	log.Printf("[%s] [Auth] Role changed to '%s' for user ID %d", as.appName, newRole, userID)
	return nil
}

// ────────────────────────────────────────────────────────────────────────────────
// Helpers
// ────────────────────────────────────────────────────────────────────────────────

// isLDAPUsername checks if username format suggests LDAP authentication
// Returns true for: "DOMAIN\username", "user@domain.com"
func isLDAPUsername(username string) bool {
	return strings.Contains(username, "\\") || strings.Contains(username, "@")
}

// normalizeUsername extracts the short username from LDAP formats
func normalizeUsername(username string) string {
	// Handle DOMAIN\username
	if strings.Contains(username, "\\") {
		parts := strings.SplitN(username, "\\", 2)
		if len(parts) == 2 {
			return parts[1]
		}
	}
	// Handle user@domain.com
	if strings.Contains(username, "@") {
		parts := strings.SplitN(username, "@", 2)
		if len(parts) == 2 {
			return parts[0]
		}
	}
	return username
}

func generateSessionID() string {
	b := make([]byte, 32)
	rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func generateRandomPassword(length int) string {
	if length < 16 {
		length = 16
	}
	buf := make([]byte, length)
	if _, err := rand.Read(buf); err != nil {
		return "admin-reset-failed-rng"
	}
	return base64.RawURLEncoding.EncodeToString(buf)[:length]
}

func isResetAuthEnabled() bool {
	v := strings.TrimSpace(os.Getenv("reset_auth"))
	if v == "" {
		v = strings.TrimSpace(os.Getenv("RESET_AUTH"))
	}
	v = strings.ToLower(v)
	return v == "1" || v == "true" || v == "yes" || v == "y" || v == "on"
}

func envBool(key string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	v = strings.ToLower(v)
	return v == "1" || v == "true" || v == "yes" || v == "y" || v == "on"
}

func envString(key string, fallback string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	return v
}

// ────────────────────────────────────────────────────────────────────────────────
// HTTP Routes and Middleware
// ────────────────────────────────────────────────────────────────────────────────

// AuthMiddleware creates HTTP middleware for authentication
// Role hierarchy: superadmin > admin > viewer
func AuthMiddleware(authSvc *AuthService, requiredRole string) func(http.Handler) http.Handler {
	roleHierarchy := map[string]int{
		"viewer":     1,
		"admin":      2,
		"superadmin": 3,
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// If auth is disabled, allow all requests
			if !authSvc.IsEnabled() {
				next.ServeHTTP(w, r)
				return
			}

			// Extract token from Authorization header
			auth := r.Header.Get("Authorization")
			if auth == "" {
				http.Error(w, "Authorization required", http.StatusUnauthorized)
				return
			}

			token := strings.TrimPrefix(auth, "Bearer ")
			if token == auth {
				http.Error(w, "Invalid authorization format", http.StatusUnauthorized)
				return
			}

			user, err := authSvc.ValidateSession(token)
			if err != nil {
				http.Error(w, err.Error(), http.StatusUnauthorized)
				return
			}

			// Check role hierarchy
			if roleHierarchy[user.Role] < roleHierarchy[requiredRole] {
				http.Error(w, "Insufficient permissions", http.StatusForbidden)
				return
			}

			// Add user to request context (using headers)
			r.Header.Set("X-User-ID", strconv.FormatInt(user.ID, 10))
			r.Header.Set("X-User-Role", user.Role)
			r.Header.Set("X-Username", user.Username)

			next.ServeHTTP(w, r)
		})
	}
}

// RegisterAuthRoutes adds authentication endpoints to the mux
func RegisterAuthRoutes(mux *http.ServeMux, authSvc *AuthService) {
	// Auth status endpoint (public)
	mux.HandleFunc("/api/auth/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"authEnabled": authSvc.IsEnabled(),
			"ldapEnabled": authSvc.IsLDAPEnabled(),
		})
	})

	// Login endpoint (public)
	mux.HandleFunc("/api/auth/login", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req LoginRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}

		resp, err := authSvc.Authenticate(&req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})

	// Logout endpoint
	mux.HandleFunc("/api/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		authSvc.Logout(token)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	// Validate session endpoint
	mux.HandleFunc("/api/auth/validate", func(w http.ResponseWriter, r *http.Request) {
		if !authSvc.IsEnabled() {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{
				"valid": true,
				"user":  nil,
			})
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if token == "" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		user, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized: "+err.Error(), http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"valid": true,
			"user":  user,
		})
	})

	// Get current user
	mux.HandleFunc("/api/auth/me", func(w http.ResponseWriter, r *http.Request) {
		if !authSvc.IsEnabled() {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(map[string]interface{}{"user": nil})
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		user, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(user)
	})

	// User management endpoints (superadmin only)
	mux.HandleFunc("/api/auth/users", func(w http.ResponseWriter, r *http.Request) {
		if !authSvc.IsEnabled() {
			http.Error(w, "Authentication is disabled", http.StatusBadRequest)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		user, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		if user.Role != "superadmin" {
			http.Error(w, "Superadmin access required", http.StatusForbidden)
			return
		}

		switch r.Method {
		case http.MethodGet:
			users, err := authSvc.ListUsers()
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(users)

		case http.MethodPost:
			var req CreateUserRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid request", http.StatusBadRequest)
				return
			}

			newUser, err := authSvc.CreateUser(&req, user.Role)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(newUser)

		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// Change password endpoint
	mux.HandleFunc("/api/auth/users/change-password", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !authSvc.IsEnabled() {
			http.Error(w, "Authentication is disabled", http.StatusBadRequest)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		requester, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var req ChangePasswordRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}
		if req.UserID == 0 {
			req.UserID = requester.ID
		}
		if strings.TrimSpace(req.NewPassword) == "" {
			http.Error(w, "newPassword is required", http.StatusBadRequest)
			return
		}

		if err := authSvc.ChangePassword(req.UserID, req.NewPassword, requester.Role, requester.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	// Delete user endpoint
	mux.HandleFunc("/api/auth/users/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !authSvc.IsEnabled() {
			http.Error(w, "Authentication is disabled", http.StatusBadRequest)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		requester, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var req struct {
			UserID int64 `json:"userId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}
		if req.UserID == 0 {
			http.Error(w, "userId is required", http.StatusBadRequest)
			return
		}

		if err := authSvc.DeleteUser(req.UserID, requester.Role, requester.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	// Change username endpoint
	mux.HandleFunc("/api/auth/users/change-username", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !authSvc.IsEnabled() {
			http.Error(w, "Authentication is disabled", http.StatusBadRequest)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		requester, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var req ChangeUsernameRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}
		if req.UserID == 0 {
			req.UserID = requester.ID
		}

		if err := authSvc.ChangeUsername(req.UserID, req.NewUsername, requester.Role, requester.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})

	// Change role endpoint (superadmin only)
	mux.HandleFunc("/api/auth/users/change-role", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		if !authSvc.IsEnabled() {
			http.Error(w, "Authentication is disabled", http.StatusBadRequest)
			return
		}

		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		requester, err := authSvc.ValidateSession(token)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		var req struct {
			UserID  int64  `json:"userId"`
			NewRole string `json:"newRole"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request", http.StatusBadRequest)
			return
		}
		if req.UserID == 0 {
			http.Error(w, "userId is required", http.StatusBadRequest)
			return
		}

		if err := authSvc.ChangeRole(req.UserID, req.NewRole, requester.Role, requester.ID); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"success":true}`))
	})
}
