# Advanced Scraper News MCP Server

A production-grade **Model Context Protocol (MCP)** server exposing **53 tools** for real-time news aggregation, web scraping, sentiment analysis, and market intelligence. Deployable to **Render** and consumable by Claude Desktop / Claude Code.

---

## Features

- **53 MCP tools** across 6 categories
- Streamable HTTP transport — works as a remote MCP server
- Indian + global market news, crypto, tech, geopolitics
- VADER sentiment analysis + custom impact scoring
- Twitter scraping with 3-tier fallback (twscrape → guest token → search cards)
- Generic web scraping (HTML, text, tables, images, metadata, crawl)
- Free-tier Render deployment ready

---

## Tool Inventory (53 total)

### 1. Core News Aggregators (10)
`get_all_news`, `get_high_impact_news`, `get_india_market_news`, `get_global_market_news`, `get_reuters_news`, `get_moneycontrol_news`, `get_twitter_market_news`, `get_crypto_news`, `get_tech_news`, `get_breaking_news`

### 2. Topic-Specific News (12)
`get_rbi_news`, `get_sebi_news`, `get_fed_news`, `get_nifty_news`, `get_sensex_news`, `get_banknifty_news`, `get_ipo_news`, `get_earnings_news`, `get_inflation_news`, `get_geopolitical_news`, `get_forex_news`, `get_commodity_news`

### 3. Search & Query (8)
`search_news`, `search_stock_news`, `search_company_news`, `search_google`, `get_news_by_source`, `get_news_by_keyword`, `get_news_by_sentiment`, `get_trending_topics`

### 4. Web Scraping (10)
`fetch_url_html`, `fetch_url_text`, `extract_article`, `extract_links`, `extract_images`, `extract_tables`, `extract_metadata`, `fetch_rss_feed`, `crawl_site`, `get_page_headers`

### 5. Analysis & Intelligence (8)
`analyze_sentiment`, `score_news_impact`, `analyze_bulk_sentiment`, `get_market_mood`, `get_news_stats`, `filter_news_by_impact`, `get_top_ranked_news`, `compare_sources`

### 6. Utilities & Meta (5)
`list_available_sources`, `list_tools_summary`, `health_check`, `get_server_info`, `clear_news_cache`

---

## Local Run

```bash
pip install -r requirements.txt
python mcp_server.py
# server at http://localhost:8000/mcp
```

---

## Deploy to Render

### Option A — One-click via `render.yaml`
1. Push this folder to a GitHub repo.
2. On Render: **New → Blueprint** → connect the repo.
3. Render auto-detects `render.yaml`, builds, and deploys.
4. Copy the public URL, e.g. `https://advanced-scraper-mcp.onrender.com`.

### Option B — Manual
1. **New → Web Service** → connect repo.
2. **Environment:** Python 3.11
3. **Build Command:** `pip install -r requirements.txt`
4. **Start Command:** `python mcp_server.py`
5. **Port:** Render auto-injects `$PORT`.

### Optional env vars (for real Twitter scraping)
```
TW_USERNAME, TW_PASSWORD, TW_EMAIL, TW_EMAIL_PASSWORD
```
Without these, Twitter falls back to guest-token + search-card modes.

---

## Add to Claude Desktop / Claude Code

Claude Desktop only speaks stdio natively, so remote HTTP MCP servers are bridged via the `mcp-remote` npm package.

### Config path
- **Windows:** `%APPDATA%\Claude\claude_desktop_config.json`
- **Mac:** `~/Library/Application Support/Claude/claude_desktop_config.json`

### Config snippet
```json
{
  "mcpServers": {
    "advanced-scraper-news": {
      "command": "npx",
      "args": [
        "-y",
        "mcp-remote",
        "https://advanced-scraper-mcp.onrender.com/mcp"
      ]
    }
  }
}
```

Replace the URL with your actual Render URL. Restart Claude Desktop — the tools will appear automatically.

### Claude Code CLI
```bash
claude mcp add --transport http advanced-scraper-news https://advanced-scraper-mcp.onrender.com/mcp
```

---

## Architecture

```
scraper.py          — low-level fetchers (Moneycontrol, Reuters, Twitter, RSS)
mcp_server.py       — FastMCP wrapper exposing 53 tools via streamable-http
render.yaml         — Render blueprint config
requirements.txt    — Python deps
```

The MCP layer is a thin adapter over `scraper.py`. All existing scraping logic is reused; tools just add parameter validation, JSON serialization, and topic-specific queries.

---

## Example Tool Calls

```python
get_all_news(limit=20)
get_high_impact_news(hours=24)
search_stock_news(symbol="RELIANCE")
analyze_sentiment(text="Markets surge on strong earnings")
get_market_mood()
extract_article(url="https://example.com/article")
```

---

## Notes

- **Free-tier Render sleeps after 15 min** of inactivity — first request after idle takes ~30 s.
- For always-on, upgrade to paid tier or use Fly.io.
- `seen_news` cache is in-memory; use `clear_news_cache` to reset.
- Twitter credentials are optional — server works without them.
