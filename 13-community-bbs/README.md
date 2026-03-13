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

## Interview Talking Points

**Q: Why proxy to a separate BBS microservice?**  
A: Social content has very different scaling characteristics (high read throughput, eventual consistency) vs. financial data (strong consistency, transactions). Separating them lets each scale independently. The monolith only enriches responses with financial context (trader stats).

**Q: How is trader data injected into post feeds efficiently?**  
A: After the BBS service returns the post list, `BatchGetStats()` runs a single Redis pipeline to load stats for all author IDs. Trader stats are merged into each post before returning — one batch lookup, not N individual lookups.

**Q: How is content moderation handled?**  
A: User-submitted content passes through a `filterWords` sanitizer in the Go layer. The BBS microservice may run additional AI moderation. User reports feed into a human review queue via the `Tencent Work` integration.
