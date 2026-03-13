# Module 01 — User Center

## Business Overview

Handles the full user lifecycle: registration, login, 2FA security, KYC identity verification, and account management. Supports multi-channel white-label deployments where each `channel_id` can have independent registration flows, KYC requirements, and security policies.

## Business Flow

```
Register ──► Email/Phone Verification ──► Account Created
                                                │
                                                ▼
                                         KYC Introduction
                                                │
                              ┌─────────────────┼──────────────────┐
                              ▼                 ▼                  ▼
                         Basic KYC       Advanced KYC       Sumsub 3rd-party
                       (ID + Selfie)  (Address proof, etc) (Auto facial verify)
```

## Key Data Models

```go
// model/user.go

type User struct {
    UserID    int64  `gorm:"primaryKey;column:user_id"`
    ChannelID int64  `gorm:"column:channel_id;index"`
    Phone     string `gorm:"column:phone;uniqueIndex"`
    Email     string `gorm:"column:email;uniqueIndex"`
    PwdHash   string `gorm:"column:pwd_hash"`
    Status    int8   `gorm:"column:status;default:1"` // 1=active, 2=banned
    CreatedAt int64  `gorm:"column:created_at;autoCreateTime"`
}

type UserAuth struct {
    ID        int64  `gorm:"primaryKey"`
    UserID    int64  `gorm:"column:user_id;index"`
    Token     string `gorm:"column:token;uniqueIndex"`
    DeviceID  string `gorm:"column:device_id"`
    ExpiredAt int64  `gorm:"column:expired_at"`
}

type UserKYC struct {
    ID         int64  `gorm:"primaryKey"`
    UserID     int64  `gorm:"column:user_id;uniqueIndex"`
    Level      int8   `gorm:"column:level"`    // 0=none, 1=basic, 2=advanced
    Status     int8   `gorm:"column:status"`   // 1=pending, 2=approved, 3=rejected
    ExternalRef string `gorm:"column:external_ref"` // Sumsub applicant ID
}
```

## Core Code

### `handler/user/account.go` — Registration & Login

```go
package handler

import (
    "crypto/sha256"
    "fmt"
    "net/http"
    "strings"

    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

type AccountHandler struct {
    svc *service.AccountService
}

func NewAccountHandler(svc *service.AccountService) *AccountHandler {
    return &AccountHandler{svc: svc}
}

// RegisterByPhone handles phone number registration
// POST /api/v1/user/register/phone
func (h *AccountHandler) RegisterByPhone(c *gin.Context) {
    var req struct {
        Phone      string `json:"phone" binding:"required"`
        PhoneArea  string `json:"phone_area" binding:"required"`
        Password   string `json:"password" binding:"required,min=8"`
        PhoneCode  string `json:"phone_code" binding:"required"`
        InviteCode string `json:"invite_code"`
        DeviceID   string `json:"device_id"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    // Normalize invite code: trim slashes, cap at 6 chars
    req.InviteCode = strings.Trim(req.InviteCode, "/")
    if len(req.InviteCode) > 6 {
        req.InviteCode = req.InviteCode[:6]
    }

    channelID := c.GetInt64("channel_id")
    result, err := h.svc.RegisterByPhone(c.Request.Context(), service.RegisterReq{
        Phone:      req.Phone,
        PhoneArea:  req.PhoneArea,
        Password:   req.Password,
        PhoneCode:  req.PhoneCode,
        InviteCode: req.InviteCode,
        DeviceID:   req.DeviceID,
        ChannelID:  channelID,
    })
    if err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, result)
}

// Login handles email/phone login with optional 2FA
// POST /api/v1/user/login
func (h *AccountHandler) Login(c *gin.Context) {
    var req struct {
        Account    string `json:"account" binding:"required"` // phone or email
        Password   string `json:"password" binding:"required"`
        GoogleCode string `json:"google_code"`
        SMSCode    string `json:"sms_code"`
        DeviceID   string `json:"device_id"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    channelID := c.GetInt64("channel_id")
    ip := c.ClientIP()

    token, err := h.svc.Login(c.Request.Context(), service.LoginReq{
        Account:    req.Account,
        Password:   req.Password,
        GoogleCode: req.GoogleCode,
        SMSCode:    req.SMSCode,
        DeviceID:   req.DeviceID,
        ChannelID:  channelID,
        IP:         ip,
    })
    if err != nil {
        response.Fail(c, http.StatusUnauthorized, err.Error())
        return
    }
    response.OK(c, gin.H{"token": token})
}
```

### `service/user/account_service.go` — Business Logic

```go
package service

import (
    "context"
    "errors"
    "fmt"
    "time"

    "golang.org/x/crypto/bcrypt"
    "yourproject/internal/model"
    "yourproject/internal/pkg/lock"
    "yourproject/internal/repository"
)

type AccountService struct {
    userRepo   *repository.UserRepo
    lockClient *lock.RedisLock
    agentSvc   *AgentRelationService
}

type RegisterReq struct {
    Phone, PhoneArea, Password, PhoneCode, InviteCode, DeviceID string
    ChannelID int64
}

// RegisterByPhone creates a new user account.
// Uses a distributed lock to prevent duplicate registration under concurrent requests.
func (s *AccountService) RegisterByPhone(ctx context.Context, req RegisterReq) (*model.User, error) {
    lockKey := fmt.Sprintf("register:phone:%s", req.Phone)

    var user *model.User
    err := s.lockClient.TryLock(ctx, lockKey, 10*time.Second, func() error {
        // Check duplicate inside lock
        if exists, _ := s.userRepo.ExistsByPhone(ctx, req.Phone, req.ChannelID); exists {
            return errors.New("phone already registered")
        }

        // Hash password with bcrypt
        hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
        if err != nil {
            return err
        }

        user = &model.User{
            ChannelID: req.ChannelID,
            Phone:     req.Phone,
            PwdHash:   string(hash),
            Status:    1,
        }

        if err := s.userRepo.Create(ctx, user); err != nil {
            return err
        }

        // Bind agent relationship if invite code provided
        if req.InviteCode != "" {
            _ = s.agentSvc.InitRelation(ctx, user.UserID, req.InviteCode, req.ChannelID)
        }
        return nil
    })

    return user, err
}
```

### `pkg/lock/redis_lock.go` — Distributed Lock

```go
package lock

import (
    "context"
    "errors"
    "time"

    "github.com/redis/go-redis/v9"
)

var ErrLockFailed = errors.New("failed to acquire lock")

type RedisLock struct {
    client *redis.Client
}

// TryLock acquires a Redis SET NX lock, executes fn, then releases.
// Guarantees fn runs exclusively — critical for financial operations.
func (l *RedisLock) TryLock(ctx context.Context, key string, ttl time.Duration, fn func() error) error {
    lockVal := fmt.Sprintf("%d", time.Now().UnixNano())

    ok, err := l.client.SetNX(ctx, key, lockVal, ttl).Result()
    if err != nil || !ok {
        return ErrLockFailed
    }
    defer func() {
        // Release only if we still own the lock (prevent accidental release)
        script := redis.NewScript(`
            if redis.call("GET", KEYS[1]) == ARGV[1] then
                return redis.call("DEL", KEYS[1])
            end
            return 0
        `)
        script.Run(ctx, l.client, []string{key}, lockVal)
    }()

    return fn()
}
```

## Process Summary

1. Client submits phone/email + verification code + password + optional invite code
2. Handler normalizes invite code (trim slashes, cap at 6 chars), then calls `AccountService.RegisterByPhone()`
3. A Redis distributed lock (`SET NX`) is acquired on the phone number to prevent duplicate concurrent registrations
4. Inside the lock: duplicate check → bcrypt password hash → insert `User` record → commit
5. If an invite code was provided, `AgentRelationService.InitRelation()` builds and stores the flattened agent hierarchy (`user_level_1` … `user_level_N`)
6. On login, credentials are verified → 2FA checked (Google Auth or SMS) → risk control (IP + device) → JWT token issued
7. KYC is channel-scoped: each channel independently configures which KYC levels are required and which business features they unlock (`kycIntroduction` builds a dynamic unlock map)
8. All sensitive operations check fine-grained permission flags (`RequirePermission` middleware) before executing any business logic
