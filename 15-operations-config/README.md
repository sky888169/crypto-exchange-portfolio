# Module 15 — Operations & Multi-Tenant Configuration

## Business Overview

Full white-label multi-tenancy. Each `channel_id` independently configures: feature flags, trading pair availability, UI content (banners, announcements), KYC requirements, commission structures, payment providers, and language packs.

## Core Code

### `service/config/channel_config_service.go`

```go
package config

import (
    "context"
    "encoding/json"
    "fmt"
    "time"

    "github.com/redis/go-redis/v9"
    "yourproject/internal/model"
    "yourproject/internal/repository"
)

type ChannelConfigService struct {
    rdb        *redis.Client
    configRepo *repository.ChannelConfigRepo
    langRepo   *repository.LangRepo
}

// GetConfig returns channel-level feature flags and settings.
// Cached in Redis for 5 minutes; invalidated on admin update.
func (s *ChannelConfigService) GetConfig(ctx context.Context, channelID int64) (*ChannelConfig, error) {
    cacheKey := fmt.Sprintf("channel:config:%d", channelID)

    // Try Redis cache
    if data, err := s.rdb.Get(ctx, cacheKey).Bytes(); err == nil {
        var conf ChannelConfig
        if err := json.Unmarshal(data, &conf); err == nil {
            return &conf, nil
        }
    }

    // Load from DB
    conf, err := s.configRepo.GetByChannelID(ctx, channelID)
    if err != nil {
        return nil, err
    }

    // Cache for 5 minutes
    data, _ := json.Marshal(conf)
    s.rdb.SetEx(ctx, cacheKey, data, 5*time.Minute)

    return conf, nil
}

// InvalidateConfig clears the cache for a channel after admin update.
func (s *ChannelConfigService) InvalidateConfig(ctx context.Context, channelID int64) {
    s.rdb.Del(ctx, fmt.Sprintf("channel:config:%d", channelID))
}
```

### `handler/site/site_handler.go` — App Startup Config

```go
// GetConfig returns feature flags, maintenance status, and announcements.
// Called on every app launch. Fully Redis-cached.
// GET /api/v1/site/config
func (h *SiteHandler) GetConfig(c *gin.Context) {
    channelID := c.GetInt64("channel_id")
    lang      := c.GetString("lang")

    conf, err := h.confSvc.GetConfig(c.Request.Context(), channelID)
    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }

    announcement, _ := h.noticeSvc.GetActiveAnnouncement(c.Request.Context(), channelID, lang)

    response.OK(c, gin.H{
        "maintenance":      conf.IsMaintenance,
        "deposit_enabled":  conf.DepositEnabled,
        "withdraw_enabled": conf.WithdrawEnabled,
        "kyc_required":     conf.KYCRequired,
        "features":         conf.FeatureFlags,  // JSON map of feature_name → bool
        "announcement":     announcement,
        "version":          h.versionSvc.GetLatest(c.GetString("app_id")),
    })
}
```

### `handler/lang/lang_handler.go` — i18n Language Pack

```go
// GetLang returns the full language pack for a channel + locale.
// Channel overrides take precedence over base strings.
// Redis-cached for 1 hour; invalidated when any string is updated.
// GET /api/v1/lang
func (h *LangHandler) GetLang(c *gin.Context) {
    channelID := c.GetInt64("channel_id")
    lang      := c.GetString("lang") // zh-CN, en-US, ja-JP, etc.

    cacheKey := fmt.Sprintf("lang:%d:%s", channelID, lang)

    // Try Redis
    if data, err := h.rdb.Get(c.Request.Context(), cacheKey).Bytes(); err == nil {
        c.Data(http.StatusOK, "application/json", data)
        return
    }

    // Merge: base strings + channel-specific overrides
    base, _     := h.langRepo.GetBase(c.Request.Context(), lang)
    overrides, _ := h.langRepo.GetChannelOverrides(c.Request.Context(), channelID, lang)

    // Channel overrides win
    merged := make(map[string]string, len(base)+len(overrides))
    for k, v := range base {
        merged[k] = v
    }
    for k, v := range overrides {
        merged[k] = v
    }

    data, _ := json.Marshal(merged)
    h.rdb.SetEx(c.Request.Context(), cacheKey, data, time.Hour)
    c.Data(http.StatusOK, "application/json", data)
}
```

### `middleware/permission.go` — Permission Flag Middleware

```go
package middleware

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

// RequirePermission returns a Gin middleware that checks a specific permission flag.
// Usage: router.POST("/withdraw", RequirePermission("withdraw"), handler.Withdraw)
func RequirePermission(permType string) gin.HandlerFunc {
    return func(c *gin.Context) {
        userID    := c.GetInt64("user_id")
        channelID := c.GetInt64("channel_id")

        permSvc := c.MustGet("perm_svc").(*service.PermissionService)
        if !permSvc.HasPermission(c.Request.Context(), userID, channelID, permType) {
            response.Fail(c, http.StatusForbidden, "no permission: "+permType)
            c.Abort()
            return
        }
        c.Next()
    }
}

// Common permission type constants
const (
    PermWithdraw              = "withdraw"
    PermSpotTrade             = "spot_trade"
    PermContractTrade         = "contract_trade"
    PermOTCBuy                = "otc_buy"
    PermOTCSell               = "otc_sell"
    PermThirdPartyDeposit     = "third_party_deposit"
)
```

## Process Summary

**Request Scoping**
1. Every incoming request carries a `channel_id` (derived from domain or JWT claim)
2. All DB queries, config lookups, permission checks, and cache keys are scoped by `channel_id`
3. A single binary serves all white-label brands with zero code branching

**App Startup Config**
1. Client calls `GET /api/v1/site/config` on launch
2. `ChannelConfigService.GetConfig()` checks Redis cache (`channel:config:{channelID}`, 5-min TTL)
3. On miss: loads from DB, marshals to JSON, caches for 5 minutes
4. Returns: maintenance flag, deposit/withdraw switches, feature flag map, latest version, active announcement

**Feature Flag Updates**
1. Admin updates a flag via admin panel
2. Update handler saves to DB + calls `InvalidateConfig(channelID)` to delete the Redis cache key
3. All subsequent app requests get the updated flags on the next cache miss

**Language Pack**
1. Client calls `GET /api/v1/lang` with `lang` header (e.g. `zh-CN`, `en-US`)
2. Cache key: `lang:{channelID}:{lang}` (1-hour TTL)
3. On miss: load base strings from `static_lang` + load channel-specific overrides from `channel_lang`
4. Merge: channel overrides win over base strings
5. Merged map cached as JSON; full pack returned — client renders all UI locally

**Permission Middleware**
1. `RequirePermission("withdraw")` middleware reads `user_id` + `channel_id` from JWT
2. Checks against per-user permission flags in DB/cache
3. Rejects request with 403 before any handler logic executes if flag is blocked
