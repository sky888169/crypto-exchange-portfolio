# Module 09 — Third-Party Payment & Fiat On-Ramp

## Business Overview

Integrates multiple fiat-to-crypto payment providers (AlchemyPay, MoonPay, Transak, etc.) using a **strategy pattern**. Each provider implements a common interface; new providers are added without touching existing logic.

## Core Code

### `service/thirdpay/provider.go` — Strategy Pattern

```go
package thirdpay

import (
    "context"
    "crypto/hmac"
    "crypto/sha256"
    "encoding/hex"
    "fmt"
    "net/url"
    "sort"
    "strings"
    "time"
)

// UrlBuilder is the common interface all payment providers must implement.
type UrlBuilder interface {
    BuildURL(ctx context.Context, req BuildURLReq) (BuildURLResp, error)
}

type BuildURLReq struct {
    ChannelID int64
    Symbol    string
    Amount    string
    Currency  string
    Address   string
}

type BuildURLResp struct {
    URL      string `json:"url"`
    Provider string `json:"provider"`
}

// Registry maps provider codes to implementations.
// Add new providers here — zero other changes needed.
var registry = map[string]UrlBuilder{
    "alchemypay": &AlchemyPay{},
    // "moonpay":  &MoonPay{},   // uncomment to activate
    // "transak":  &Transak{},
}

// GetProvider resolves a provider by code, falling back to DefaultProvider.
func GetProvider(code string) UrlBuilder {
    if p, ok := registry[strings.ToLower(code)]; ok {
        return p
    }
    return &DefaultProvider{}
}

// AlchemyPay implementation — builds HMAC-signed redirect URL.
type AlchemyPay struct{}

func (a *AlchemyPay) BuildURL(ctx context.Context, req BuildURLReq) (BuildURLResp, error) {
    conf, err := getChannelConfig(ctx, req.ChannelID, "alchemypay")
    if err != nil {
        return BuildURLResp{}, err
    }

    params := map[string]string{
        "appId":        conf.AppID,
        "network":      req.Symbol,
        "amount":       req.Amount,
        "fiatCurrency": req.Currency,
        "address":      req.Address,
        "timestamp":    fmt.Sprintf("%d", time.Now().UnixMilli()),
    }

    // Sort keys for deterministic signature
    keys := make([]string, 0, len(params))
    for k := range params {
        keys = append(keys, k)
    }
    sort.Strings(keys)

    var parts []string
    for _, k := range keys {
        parts = append(parts, k+"="+params[k])
    }
    signStr := strings.Join(parts, "&")

    mac := hmac.New(sha256.New, []byte(conf.SecretKey))
    mac.Write([]byte(signStr))
    params["sign"] = hex.EncodeToString(mac.Sum(nil))

    u, _ := url.Parse(conf.BaseURL)
    q := u.Query()
    for k, v := range params {
        q.Set(k, v)
    }
    u.RawQuery = q.Encode()

    return BuildURLResp{URL: u.String(), Provider: "alchemypay"}, nil
}
```

### `handler/payment/payment_handler.go`

```go
// FetchOtcURL returns the redirect URL for the requested payment provider.
// POST /api/v1/payment/otc-url
func (h *PaymentHandler) FetchOtcURL(c *gin.Context) {
    var req struct {
        PaymentCode string `json:"payment_code" binding:"required"`
        Symbol      string `json:"symbol"`
        Amount      string `json:"amount"`
        Currency    string `json:"currency"`
        Address     string `json:"address"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    channelID := c.GetInt64("channel_id")
    provider  := thirdpay.GetProvider(req.PaymentCode)

    resp, err := provider.BuildURL(c.Request.Context(), thirdpay.BuildURLReq{
        ChannelID: channelID,
        Symbol:    req.Symbol,
        Amount:    req.Amount,
        Currency:  req.Currency,
        Address:   req.Address,
    })
    if err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, resp)
}
```

### `service/thirdpay/callback_service.go` — Webhook Handler

```go
// HandleCallback processes payment provider webhooks.
// Verifies HMAC signature, then idempotently credits user wallet.
func (s *CallbackService) HandleAlchemyPay(ctx context.Context, params map[string]string) error {
    // 1. Verify signature
    if err := s.verifyAlchemySign(params); err != nil {
        return fmt.Errorf("invalid signature: %w", err)
    }

    orderID := params["orderId"]

    // 2. Idempotency: check if already settled (unique index on order_id)
    if settled, _ := s.thirdOrderRepo.IsSettled(ctx, orderID); settled {
        return nil // already processed, return success to stop retries
    }

    userID, _  := strconv.ParseInt(params["userId"], 10, 64)
    amount, _  := decimal.NewFromString(params["cryptoAmount"])
    itemID, _  := strconv.ParseInt(params["itemId"], 10, 64)

    // 3. Credit user wallet + record order (in transaction)
    return s.db.Transaction(func(tx *gorm.DB) error {
        if err := s.coinRepo.IncreaseUsable(tx, userID, itemID, amount); err != nil {
            return err
        }
        return s.thirdOrderRepo.Create(tx, &model.ThirdTradeOrder{
            ThirdOrderID: orderID,
            UserID:       userID,
            ItemID:       itemID,
            Amount:       amount,
            Provider:     "alchemypay",
        })
    })
}
```

## Process Summary

**URL Generation Flow**
1. User selects a payment provider (e.g. AlchemyPay) and submits symbol / amount / currency / address
2. Handler resolves the provider via `GetProvider(code)` — falls back to `DefaultProvider` for unknown codes
3. Provider loads channel-scoped API credentials from `static_otc_third_payment_key` table
4. HMAC-signed redirect URL built with sorted query params → returned to client
5. Client is redirected to provider's checkout page with amount and address pre-filled

**Webhook Settlement Flow**
1. Provider sends callback to `/internal/payment/callback/{provider}`
2. HMAC signature verified against shared secret
3. Idempotency check: `ThirdTradeOrder.IsSettled(orderId)` — if already settled, return HTTP 200 immediately
4. DB transaction: `IncreaseUsable(user, cryptoAmount)` + insert `ThirdTradeOrder` with unique `third_order_id`
5. Unique index on `third_order_id` provides a second safety net against duplicate inserts

**Adding a New Provider**
1. Implement the `UrlBuilder` interface (`BuildURL` method)
2. Add one entry to the `registry` map — zero other code changes needed
