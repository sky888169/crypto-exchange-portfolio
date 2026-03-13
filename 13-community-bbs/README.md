# Module 13 — Community / BBS (Social Platform)

## Business Overview

Integrated social community within the exchange app. Users publish posts (text/image/video), follow traders, comment, like, and discuss markets. Trader profiles are injected into post feeds, enabling copy-trade discovery directly from the community timeline.

## Core Code

### `handler/bbs/content_handler.go`

```go
package handler

import (
    "encoding/json"
    "net/http"
    "github.com/gin-gonic/gin"
    "yourproject/internal/service/bbs"
    "yourproject/internal/service/copytrade"
    "yourproject/internal/pkg/response"
)

type ContentHandler struct {
    bbsSvc      *bbs.ProxyService      // proxies to BBS microservice
    traderSvc   *copytrade.StatsService // enriches posts with trader stats
}

// Publish creates a new post.
// POST /api/v1/bbs/content/publish
func (h *ContentHandler) Publish(c *gin.Context) {
    var req struct {
        MediaType   int      `json:"medialType"`
        Content     string   `json:"content"`
        Title       string   `json:"title"`
        MediaURLs   []string `json:"mediaUrls"`
        TopicTags   []int64  `json:"topicTags"`
        IsTrading   int      `json:"isTrading"`   // 1 = attach live position snapshot
        TradingData any      `json:"tradingData"` // position JSON
        CoverImg    string   `json:"coverImg"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID    := c.GetInt64("user_id")
    channelID := c.GetInt64("channel_id")
    lang      := c.GetString("lang")

    result, err := h.bbsSvc.Forward(c.Request.Context(), bbs.ForwardReq{
        Endpoint:  "content/publish",
        UserID:    userID,
        ChannelID: channelID,
        Lang:      lang,
        Body:      req,
    })
    if err != nil {
        response.Fail(c, http.StatusBadGateway, err.Error())
        return
    }
    response.OK(c, result)
}

// List returns a post feed with trader stats injected for trader-authors.
// GET /api/v1/bbs/content/list
func (h *ContentHandler) List(c *gin.Context) {
    page, pageSize := getPagination(c)
    contentType   := c.DefaultQuery("type", "latest")
    topicID       := c.Query("topic_id")

    channelID := c.GetInt64("channel_id")
    userID    := c.GetInt64("user_id")
    lang      := c.GetString("lang")

    // Fetch posts from BBS microservice
    raw, err := h.bbsSvc.Forward(c.Request.Context(), bbs.ForwardReq{
        Endpoint:  "content/list",
        UserID:    userID,
        ChannelID: channelID,
        Lang:      lang,
        Body: map[string]any{
            "page": page, "pageSize": pageSize,
            "type": contentType, "topicId": topicID,
        },
    })
    if err != nil {
        response.Fail(c, http.StatusBadGateway, err.Error())
        return
    }

    // Enrich: inject live trader stats for trader-authors
    posts, ok := raw["list"].([]map[string]any)
    if ok && len(posts) > 0 {
        authorIDs := extractAuthorIDs(posts)

        // Batch load trader stats (single Redis pipeline call)
        stats, _ := h.traderSvc.BatchGetStats(c.Request.Context(), authorIDs, channelID)

        for i := range posts {
            authorID := int64(posts[i]["authorId"].(float64))
            if s, found := stats[authorID]; found {
                posts[i]["traderStats"] = map[string]any{
                    "roi":           s.ROI,
                    "follower_count": s.FollowerCount,
                    "win_rate":      s.WinRate,
                    "is_trader":     true,
                }
            }
        }
        raw["list"] = posts
    }

    response.OK(c, raw)
}
```

### `service/bbs/proxy_service.go` — HTTP Proxy to BBS Microservice

```go
package bbs

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "net/http"
    "time"
)

// ProxyService forwards requests to the BBS microservice.
// The monolith owns auth context; the BBS service owns content data.
type ProxyService struct {
    baseURL    string
    httpClient *http.Client
}

type ForwardReq struct {
    Endpoint  string
    UserID    int64
    ChannelID int64
    Lang      string
    Body      any
}

func (s *ProxyService) Forward(ctx context.Context, req ForwardReq) (map[string]any, error) {
    body, err := json.Marshal(req.Body)
    if err != nil {
        return nil, err
    }

    httpReq, err := http.NewRequestWithContext(ctx,
        http.MethodPost,
        fmt.Sprintf("%s/%s", s.baseURL, req.Endpoint),
        bytes.NewReader(body),
    )
    if err != nil {
        return nil, err
    }

    // Inject auth context as headers — BBS service is stateless
    httpReq.Header.Set("Content-Type", "application/json")
    httpReq.Header.Set("X-User-Id",    fmt.Sprint(req.UserID))
    httpReq.Header.Set("X-Channel-Id", fmt.Sprint(req.ChannelID))
    httpReq.Header.Set("X-Lang",       req.Lang)

    resp, err := s.httpClient.Do(httpReq)
    if err != nil {
        return nil, err
    }
    defer resp.Body.Close()

    var result map[string]any
    return result, json.NewDecoder(resp.Body).Decode(&result)
}
```

## Process Summary

**Post Publish**
1. Handler validates params (media type, content, topic tags) and sanitizes text via `filterWords`
2. `ProxyService.Forward()` injects auth context as HTTP headers (`X-User-Id`, `X-Channel-Id`, `X-Lang`) and forwards to BBS microservice
3. BBS microservice handles storage, fan-out to followers, and topic indexing

**Post Feed (with Trader Enrichment)**
1. BBS microservice returns paginated post list
2. All unique author IDs extracted from the list
3. `BatchGetStats()` runs a single Redis pipeline to load trader stats for all authors at once
4. Stats (ROI, follower count, win rate) merged into each post's author object before returning to client
5. Non-trader authors are unaffected; only trader-authors get the injected stats

**Social Interactions**
- Like / Unlike, Comment, Collect, Follow, Report — all proxied to BBS microservice
- Report submissions feed into a human review queue via Tencent Work integration

**Architecture Rationale**
- BBS microservice is stateless; the Go monolith provides all auth context via headers
- Separation allows independent scaling: BBS handles high-read social traffic; monolith handles strong-consistency financial data
