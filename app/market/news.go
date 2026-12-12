package market

import (
	"context"
	"fmt"
	"net/url"
	"time"
)

// pressReleasesCost is what one /press_releases call costs in credits.
const pressReleasesCost = 1

// News is one news item about a symbol.
type News struct {
	ID        string
	Published time.Time
	Title     string
}

// PressReleases returns the symbol's most recent news items. A symbol the
// API has no news for yields none.
func (c *Client) PressReleases(ctx context.Context, symbol string, priority Priority) ([]News, error) {
	var body struct {
		Items []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
		} `json:"press_releases"`
	}
	if err := c.get(ctx, "/press_releases", url.Values{"symbol": {symbol}}, pressReleasesCost, priority, &body); err != nil {
		return nil, err
	}
	news := make([]News, 0, len(body.Items))
	for _, item := range body.Items {
		published, err := time.Parse(time.RFC3339, item.Datetime)
		if err != nil {
			return nil, fmt.Errorf("twelve data: press_releases %s: datetime %q is in an unknown format", symbol, item.Datetime)
		}
		if item.ID == "" {
			continue
		}
		news = append(news, News{ID: item.ID, Published: published.UTC(), Title: item.Title})
	}
	return news, nil
}
