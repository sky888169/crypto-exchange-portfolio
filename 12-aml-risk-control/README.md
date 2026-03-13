# Module 12 — AML / Risk Control & Compliance

## Business Overview

Multi-layer compliance: AML proof-of-funds submission (uploaded to AWS S3), behavioral risk scoring, asset freezing, IP/device blacklist, and withdrawal audit pipelines.

## Key Data Models

```go
// model/aml.go

type AMLMaterial struct {
    ID        int64  `gorm:"primaryKey"`
    UserID    int64  `gorm:"column:user_id;index"`
    FileURL   string `gorm:"column:file_url"` // S3 URL, not binary in DB
    FileType  string `gorm:"column:file_type"` // pdf/mp4/mov
    Status    int8   `gorm:"column:status"`    // 1=pending,2=approved,3=rejected
    CreatedAt int64  `gorm:"column:created_at;autoCreateTime"`
}

type AssetFreeze struct {
    ID          int64           `gorm:"primaryKey"`
    UserID      int64           `gorm:"column:user_id;index"`
    ItemID      int64           `gorm:"column:item_id"`
    Amount      decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    Reason      string          `gorm:"column:reason"`
    OperatorID  int64           `gorm:"column:operator_id"` // admin who froze
    Status      string          `gorm:"column:status"`      // frozen/unfrozen
}
```

## Core Code

### `service/aml/prove_service.go` — Proof Submission

```go
package service

import (
    "context"
    "errors"
    "fmt"
    "path/filepath"
    "strings"
    "time"

    "github.com/redis/go-redis/v9"
    "yourproject/internal/model"
    "yourproject/internal/pkg/aws"
)

// AML review queue — sorted by submission time (ZADD with Unix timestamp as score)
const amlReviewQueueKey = "aml_prove:uid:zset"

var allowedTypes = map[string]bool{
    ".pdf": true,
    ".mp4": true,
    ".mov": true,
}

type AMLProveService struct {
    db          *gorm.DB
    materialRepo *repository.AMLMaterialRepo
    rdb         *redis.Client
    s3Client    *aws.S3Client
    logger      *zap.Logger
}

// UploadMaterial validates, uploads to S3, and records the material.
func (s *AMLProveService) UploadMaterial(ctx context.Context,
    userID int64, fileName string, fileData []byte, mimeType string) (string, error) {

    // File size cap: 50 MB
    const maxSize = 50 * 1024 * 1024
    if len(fileData) > maxSize {
        return "", errors.New("file exceeds 50MB limit")
    }

    // Extension whitelist
    ext := strings.ToLower(filepath.Ext(fileName))
    if !allowedTypes[ext] {
        return "", fmt.Errorf("unsupported file type: %s", ext)
    }

    // Generate unique S3 path: aml/{YYYYMMDD}/{random}{ext}
    day     := time.Now().Format("20060102")
    randSfx := generateRandSuffix(8)
    s3Key   := fmt.Sprintf("aml/%s/%d_%s%s", day, userID, randSfx, ext)

    s3URL, err := s.s3Client.Upload(ctx, s3Key, fileData, mimeType)
    if err != nil {
        s.logger.Error("S3 upload failed", zap.String("key", s3Key), zap.Error(err))
        return "", errors.New("file upload failed")
    }

    if err := s.materialRepo.Create(ctx, &model.AMLMaterial{
        UserID:   userID,
        FileURL:  s3URL,
        FileType: strings.TrimPrefix(ext, "."),
        Status:   1, // pending review
    }); err != nil {
        return "", err
    }

    // Add to review queue (FIFO by submission time)
    s.rdb.ZAdd(ctx, amlReviewQueueKey, redis.Z{
        Score:  float64(time.Now().Unix()),
        Member: userID,
    })

    return s3URL, nil
}
```

### `service/aml/freeze_service.go` — Asset Freeze

```go
// FreezeAsset moves funds from usable → frozen for AML compliance.
// Only admin-triggered; creates an audit trail.
func (s *AMLService) FreezeAsset(ctx context.Context,
    operatorID, targetUserID, itemID int64,
    amount decimal.Decimal, reason string) error {

    lockKey := fmt.Sprintf("freeze_asset:%d:%d", targetUserID, itemID)
    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Move from usable → frozen (total balance unchanged)
            if err := s.coinRepo.DecreaseUsable(tx, targetUserID, itemID, amount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseFrozen(tx, targetUserID, itemID, amount); err != nil {
                return err
            }
            // Audit record
            return s.freezeRepo.Create(tx, &model.AssetFreeze{
                UserID:     targetUserID,
                ItemID:     itemID,
                Amount:     amount,
                Reason:     reason,
                OperatorID: operatorID,
                Status:     "frozen",
            })
        })
    })
}
```

### `service/risk/risk_control_service.go`

```go
// CheckWithdrawRisk runs pre-withdrawal risk checks in sequence.
// Any failure returns an error and blocks the withdrawal.
func (s *RiskControlService) CheckWithdrawRisk(ctx context.Context,
    userID int64, ip, deviceID string) error {

    // 1. IP blacklist (Redis SET lookup — O(1))
    if s.rdb.SIsMember(ctx, "risk:ip:blacklist", ip).Val() {
        return errors.New("IP is blacklisted")
    }

    // 2. Withdrawal frequency limit: max 5 per hour
    freqKey   := fmt.Sprintf("risk:withdraw:freq:%d", userID)
    count, _  := s.rdb.Incr(ctx, freqKey).Result()
    if count == 1 {
        s.rdb.Expire(ctx, freqKey, time.Hour)
    }
    if count > 5 {
        return errors.New("withdrawal frequency limit exceeded")
    }

    // 3. Wind control behavioral score
    score, err := s.windSvc.GetScore(ctx, userID)
    if err == nil && score >= s.windSvc.HighRiskThreshold {
        return errors.New("account flagged by risk control")
    }

    // 4. Whitelist bypass for trusted accounts (e.g., VIP, market makers)
    if s.rdb.SIsMember(ctx, "risk:whitelist", userID).Val() {
        return nil
    }

    return nil
}
```

## Process Summary

**Pre-operation Risk Check (every withdrawal / large trade)**
1. IP checked against Redis blacklist (`SISMEMBER risk:ip:blacklist`)
2. Withdrawal frequency checked via Redis counter (`INCR` + `EXPIRE 1h`); blocked if > 5/hour
3. Wind control behavioral score fetched; blocked if score ≥ high-risk threshold
4. Whitelist check — trusted accounts (VIP, market makers) bypass wind control

**AML Proof Submission**
1. User uploads PDF / MP4 / MOV (max 50MB); file type and extension validated
2. Unique S3 key generated: `aml/{YYYYMMDD}/{userID}_{random}{ext}`
3. File uploaded to AWS S3; only the URL stored in `aml_material` (no binary in DB)
4. User added to Redis sorted set (`ZADD aml_prove:uid:zset score=timestamp`) for FIFO compliance review queue

**Asset Freeze (admin-triggered)**
1. Admin calls freeze API with `targetUserID`, `itemID`, `amount`, `reason`
2. Redis lock acquired on `freeze_asset:{userID}:{itemID}`
3. DB transaction: `DecreaseUsable` + `IncreaseFrozen` → total balance unchanged, only spendable portion reduced
4. Audit record inserted with `operator_id` for full traceability

**Unfreeze**
1. Admin reviews and approves unfreeze
2. DB transaction: `DecreaseFrozen` + `IncreaseUsable` + reversal audit record inserted
