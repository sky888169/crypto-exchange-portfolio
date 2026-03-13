# Module 16 — Internal API (Inter-Service Communication)

## Business Overview

Internal-only HTTP endpoints for communication between platform microservices (matching engine, wallet service, KYC provider) and the main backend. Secured via shared secret, not exposed to the public internet.

## Core Code

### `middleware/internal_auth.go` — Internal Token Verification

```go
package middleware

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "yourproject/internal/config"
    "yourproject/internal/pkg/response"
)

// InternalAuth verifies the shared X-Internal-Token header.
// Used on all /internal/* routes — never exposed to public internet.
func InternalAuth() gin.HandlerFunc {
    return func(c *gin.Context) {
        token := c.GetHeader("X-Internal-Token")
        if token != config.Get().InternalAPIToken {
            response.Fail(c, http.StatusUnauthorized, "unauthorized")
            c.Abort()
            return
        }
        c.Next()
    }
}
```

### `handler/internal/assets_handler.go` — Balance Operations

```go
package internal

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "github.com/shopspring/decimal"
    "yourproject/internal/model"
    "yourproject/internal/pkg/response"
)

type InternalAssetsHandler struct {
    coinRepo *repository.UserCoinRepo
    logRepo  *repository.UserCoinLogRepo
    db       *gorm.DB
}

// AddBalance credits a user's balance after a trade settles.
// Called by matching engine after each fill.
// POST /internal/assets/add
func (h *InternalAssetsHandler) AddBalance(c *gin.Context) {
    var req struct {
        UserID       int64  `json:"user_id" binding:"required"`
        ItemID       int64  `json:"item_id" binding:"required"`
        Amount       string `json:"amount" binding:"required"`
        BusinessType int32  `json:"business_type" binding:"required"`
        OrderID      string `json:"order_id" binding:"required"` // idempotency key
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    amount, _ := decimal.NewFromString(req.Amount)

    // Idempotency check — reject replays before any DB write
    if settled, _ := h.logRepo.IsOrderSettled(c.Request.Context(), req.OrderID, req.BusinessType); settled {
        response.OK(c, gin.H{"status": "already_settled"})
        return
    }

    err := h.db.Transaction(func(tx *gorm.DB) error {
        if err := h.coinRepo.IncreaseUsable(tx, req.UserID, req.ItemID, amount); err != nil {
            return err
        }
        return h.logRepo.Add(tx, &model.UserCoinLog{
            UserID:       req.UserID,
            ItemID:       req.ItemID,
            Amount:       amount,
            BusinessType: req.BusinessType,
            OrderID:      req.OrderID, // unique index — prevents duplicate insert
        })
    })
    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }
    response.OK(c, gin.H{"status": "ok"})
}

// GetBalance queries a user's balance for a specific asset and account type.
// GET /internal/assets/balance
func (h *InternalAssetsHandler) GetBalance(c *gin.Context) {
    var req struct {
        UserID      int64 `form:"user_id" binding:"required"`
        ItemID      int64 `form:"item_id" binding:"required"`
        AccountType int8  `form:"account_type" binding:"required"`
    }
    if err := c.ShouldBindQuery(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    coin, err := h.coinRepo.GetByUserItem(c.Request.Context(), req.UserID, req.ItemID, req.AccountType)
    if err != nil {
        response.Fail(c, http.StatusNotFound, err.Error())
        return
    }

    response.OK(c, gin.H{
        "usable": coin.Usable.String(),
        "frozen": coin.Frozen.String(),
        "total":  coin.Usable.Add(coin.Frozen).String(),
    })
}
```

### `handler/internal/swap_handler.go` — Flash Exchange Settlement

```go
// SwapSettle settles a completed flash exchange.
// Debits source asset (from frozen) and credits target asset.
// POST /internal/swap/settle
func (h *InternalSwapHandler) SwapSettle(c *gin.Context) {
    var req struct {
        UserID      int64  `json:"user_id" binding:"required"`
        FromItemID  int64  `json:"from_item_id" binding:"required"`
        FromAmount  string `json:"from_amount" binding:"required"`
        ToItemID    int64  `json:"to_item_id" binding:"required"`
        ToAmount    string `json:"to_amount" binding:"required"`
        SwapOrderID string `json:"swap_order_id" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    fromAmt, _ := decimal.NewFromString(req.FromAmount)
    toAmt, _   := decimal.NewFromString(req.ToAmount)

    // Idempotency
    if settled, _ := h.swapRepo.IsSettled(c.Request.Context(), req.SwapOrderID); settled {
        response.OK(c, gin.H{"status": "already_settled"})
        return
    }

    err := h.db.Transaction(func(tx *gorm.DB) error {
        // Debit source from frozen (locked at order creation)
        if err := h.coinRepo.DecreaseFrozen(tx, req.UserID, req.FromItemID, fromAmt); err != nil {
            return err
        }
        // Credit destination to usable
        if err := h.coinRepo.IncreaseUsable(tx, req.UserID, req.ToItemID, toAmt); err != nil {
            return err
        }
        // Log both legs
        h.logRepo.Add(tx, &model.UserCoinLog{UserID: req.UserID, ItemID: req.FromItemID,
            Amount: fromAmt.Neg(), BusinessType: model.LogTypeSwapOut, OrderID: req.SwapOrderID + ":out"})
        h.logRepo.Add(tx, &model.UserCoinLog{UserID: req.UserID, ItemID: req.ToItemID,
            Amount: toAmt, BusinessType: model.LogTypeSwapIn, OrderID: req.SwapOrderID + ":in"})
        return h.swapRepo.MarkSettled(tx, req.SwapOrderID)
    })

    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }
    response.OK(c, gin.H{"status": "ok"})
}
```

### `handler/internal/kyc_handler.go` — KYC Result Callback

```go
// UpdateKYCResult processes KYC verification results from Sumsub.
// POST /internal/kyc/result
func (h *InternalKYCHandler) UpdateKYCResult(c *gin.Context) {
    var req struct {
        UserID      int64  `json:"user_id" binding:"required"`
        KYCLevel    int8   `json:"kyc_level" binding:"required"`
        Result      string `json:"result" binding:"required,oneof=approved rejected"`
        ExternalRef string `json:"external_ref" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    if req.Result == "approved" {
        if err := h.kycSvc.Approve(c.Request.Context(), req.UserID, req.KYCLevel, req.ExternalRef); err != nil {
            response.Fail(c, http.StatusInternalServerError, err.Error())
            return
        }
        // Trigger post-KYC feature unlocks asynchronously
        go h.confSvc.TriggerKYCUnlocks(context.Background(), req.UserID, req.KYCLevel)
    } else {
        h.kycSvc.Reject(c.Request.Context(), req.UserID, req.KYCLevel, req.ExternalRef)
    }

    response.OK(c, gin.H{"status": "ok"})
}
```

## Process Summary

**Authentication**
1. All `/internal/*` routes pass through `InternalAuth` middleware
2. `X-Internal-Token` header verified against shared secret in config
3. Routes additionally restricted to internal network IPs at infrastructure level (nginx/VPC)

**Trade Settlement (matching engine → `AddBalance`)**
1. Engine calls `POST /internal/assets/add` after each fill
2. `IsOrderSettled(orderID, businessType)` checked — if already settled, return `already_settled` (HTTP 200) immediately
3. DB transaction: `IncreaseUsable(userID, itemID, amount)` + insert `UserCoinLog` with `order_id`
4. Unique index on `(order_id, business_type)` in `user_coin_log` provides second-layer duplicate protection

**Swap Settlement (swap engine → `SwapSettle`)**
1. Idempotency check on `swap_order_id`
2. DB transaction: `DecreaseFrozen(fromItem)` + `IncreaseUsable(toItem)` + two `UserCoinLog` entries (`:out` and `:in` suffixed order IDs) + mark swap settled
3. `DecreaseFrozen` used (not `DecreaseUsable`) because source asset was moved to frozen at swap creation time

**KYC Result Callback (Sumsub → `UpdateKYCResult`)**
1. Sumsub calls `POST /internal/kyc/result` with `result=approved|rejected`
2. On `approved`: `KYCService.Approve()` updates user's KYC level → post-KYC feature unlocks triggered asynchronously in a goroutine
3. On `rejected`: `KYCService.Reject()` updates status; user notified

**Balance Query (`GetBalance`)**
1. Called by other microservices needing to verify a user's balance before operations
2. Returns `usable`, `frozen`, and `total` for a given `(userID, itemID, accountType)`
