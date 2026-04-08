"""
Advanced News & Scraper MCP Server
===================================
53 tools for news aggregation, web scraping, sentiment analysis,
and market intelligence. Real-time via SSE transport with 48-hour
rolling window filter. Deployable to Render.
"""
import os
import json
import time
import re
import threading
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Optional, List, Dict, Any
from urllib.parse import urlparse, quote_plus

import feedparser
import requests
from bs4 import BeautifulSoup
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from mcp.server.fastmcp import FastMCP

# Reuse helpers from existing scraper
from scraper import (
    build_news_item,
    get_news_score,
    get_impact,
    fetch_moneycontrol_html,
    fetch_reuters_news,
    fetch_twitter_news,
    fetch_news,
    RSS_FEEDS,
    BULLISH_KEYWORDS,
    BEARISH_KEYWORDS,
    FINANCIAL_KEYWORDS,
    GEOPOLITICAL_KEYWORDS,
    HIGH_IMPACT,
    KEYWORDS,
)

mcp = FastMCP("advanced-scraper-news")
analyzer = SentimentIntensityAnalyzer()
UA = {"User-Agent": "Mozilla/5.0 (compatible; AdvancedScraperMCP/1.0)"}

# -------------------------------------------------------------------
# Extended RSS sources
# -------------------------------------------------------------------
EXTRA_FEEDS = {
    "LiveMint":        "https://www.livemint.com/rss/markets",
    "BusinessStandard":"https://www.business-standard.com/rss/markets-106.rss",
    "Moneycontrol_RSS":"https://www.moneycontrol.com/rss/business.xml",
    "ET_Markets":      "https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms",
    "ET_Economy":      "https://economictimes.indiatimes.com/news/economy/rssfeeds/1373380680.cms",
    "ET_Stocks":       "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
    "FinancialExpress":"https://www.financialexpress.com/market/feed/",
    "HinduBusiness":   "https://www.thehindubusinessline.com/markets/feeder/default.rss",
    "YahooFinance":    "https://finance.yahoo.com/news/rssindex",
    "CNBC_Top":        "https://www.cnbc.com/id/100003114/device/rss/rss.html",
    "CNBC_Economy":    "https://www.cnbc.com/id/20910258/device/rss/rss.html",
    "BBC_Business":    "https://feeds.bbci.co.uk/news/business/rss.xml",
    "NYT_Business":    "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml",
    "Bloomberg":       "https://feeds.bloomberg.com/markets/news.rss",
    "Reuters_Biz":     "https://news.google.com/rss/search?q=site:reuters.com+business&hl=en-US",
    "CoinTelegraph":   "https://cointelegraph.com/rss",
    "CoinDesk":        "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "TechCrunch":      "https://techcrunch.com/feed/",
    "TheVerge":        "https://www.theverge.com/rss/index.xml",
    "Reddit_Stocks":   "https://www.reddit.com/r/stocks/.rss",
    "Reddit_Invest":   "https://www.reddit.com/r/investing/.rss",
    "Reddit_Crypto":   "https://www.reddit.com/r/cryptocurrency/.rss",
    "AlJazeera":       "https://www.aljazeera.com/xml/rss/all.xml",
}

# -------------------------------------------------------------------
# Internal helpers
# -------------------------------------------------------------------
def _parse_feed(url: str, source: str, limit: int = 20) -> List[Dict]:
    items = []
    try:
        feed = feedparser.parse(url)
        for entry in feed.entries[:limit]:
            items.append(build_news_item(
                source,
                entry.get("title", ""),
                entry.get("link", ""),
                entry.get("summary", ""),
                entry.get("published", "")
            ))
    except Exception as e:
        return [{"error": f"{source}: {e}"}]
    return items

def _google_news(query: str, region: str = "IN", limit: int = 20) -> List[Dict]:
    gl = region.upper()
    hl = f"en-{gl}"
    url = f"https://news.google.com/rss/search?q={quote_plus(query)}&hl={hl}&gl={gl}&ceid={gl}:en"
    return _parse_feed(url, f"GoogleNews:{query[:30]}", limit)

def _fetch_html(url: str) -> str:
    r = requests.get(url, headers=UA, timeout=15)
    r.raise_for_status()
    return r.text

def _ok(data: Any) -> str:
    return json.dumps(data, default=str, ensure_ascii=False, indent=2)

# -------------------------------------------------------------------
# 48-hour window filter + real-time cache
# -------------------------------------------------------------------
WINDOW_HOURS = 48
_live_cache: Dict[str, Any] = {"news": [], "updated": 0, "lock": threading.Lock()}

def _parse_any_date(s: str) -> Optional[datetime]:
    """Parse RSS / ISO / common date strings to UTC datetime."""
    if not s:
        return None
    try:
        d = parsedate_to_datetime(s)
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return d.astimezone(timezone.utc)
    except Exception:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            return datetime.strptime(s[:19], fmt).replace(tzinfo=timezone.utc)
        except Exception:
            continue
    return None

def _within_window(item: Dict, hours: int = WINDOW_HOURS) -> bool:
    """Keep items published within the last N hours; items without dates kept."""
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    d = _parse_any_date(item.get("published") or item.get("timestamp", ""))
    if d is None:
        return True  # unknown date → include (fresh scrape)
    return d >= cutoff

def _filter_window(items: List[Dict], hours: int = WINDOW_HOURS) -> List[Dict]:
    return [i for i in items if _within_window(i, hours)]

def _refresh_live_cache(force: bool = False) -> List[Dict]:
    """Refresh cached news if older than 60s. Thread-safe."""
    now = time.time()
    with _live_cache["lock"]:
        if not force and _live_cache["news"] and (now - _live_cache["updated"]) < 60:
            return _live_cache["news"]
        try:
            fresh = fetch_news()
            fresh = _filter_window(fresh, WINDOW_HOURS)
            fresh.sort(key=lambda x: x.get("score", 0), reverse=True)
            _live_cache["news"] = fresh
            _live_cache["updated"] = now
        except Exception as e:
            print(f"[live cache] refresh error: {e}")
        return _live_cache["news"]

def _background_refresher():
    """Background thread: refresh news cache every 60 seconds for real-time delivery."""
    while True:
        try:
            _refresh_live_cache(force=True)
            print(f"[live cache] refreshed: {len(_live_cache['news'])} items @ {datetime.now()}")
        except Exception as e:
            print(f"[live cache] bg error: {e}")
        time.sleep(60)

# ===================================================================
# TOOL GROUP 1 — Core News Aggregators (10)
# ===================================================================
@mcp.tool()
def get_all_news(limit: int = 50, hours: int = 48) -> str:
    """Aggregate REAL-TIME news from ALL sources within the last N hours (default 48).
    Uses 60-second refreshing cache. Returns ranked items with sentiment & impact."""
    news = _filter_window(_refresh_live_cache(), hours)
    news.sort(key=lambda x: x.get("score", 0), reverse=True)
    return _ok({
        "window_hours": hours,
        "total": len(news),
        "last_refresh": datetime.fromtimestamp(_live_cache["updated"]).isoformat(),
        "items": news[:limit],
    })

@mcp.tool()
def get_high_impact_news(hours: int = 48, limit: int = 30) -> str:
    """Return ONLY high/critical impact market-moving news from the last N hours (default 48)."""
    news = _filter_window(_refresh_live_cache(), hours)
    filtered = [n for n in news if n.get("impact") in ("HIGH", "CRITICAL")]
    return _ok({
        "window_hours": hours,
        "count": len(filtered),
        "items": filtered[:limit],
    })

@mcp.tool()
def get_realtime_news(hours: int = 48, force_refresh: bool = False) -> str:
    """Get freshest news with optional force refresh. Streams from 60s live cache.
    Returns items within the last N hours (default 48)."""
    news = _refresh_live_cache(force=force_refresh)
    news = _filter_window(news, hours)
    return _ok({
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "window_hours": hours,
        "total": len(news),
        "cache_age_seconds": int(time.time() - _live_cache["updated"]),
        "items": news,
    })

@mcp.tool()
def get_live_feed_delta(since_seconds: int = 300) -> str:
    """Get news items added/seen in the last N seconds — for polling/SSE clients
    that want only new items since their last fetch."""
    news = _refresh_live_cache()
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=since_seconds)
    delta = []
    for n in news:
        ts = _parse_any_date(n.get("timestamp", ""))
        if ts and ts >= cutoff:
            delta.append(n)
    return _ok({
        "since_seconds": since_seconds,
        "new_items": len(delta),
        "items": delta,
    })

@mcp.tool()
def get_india_market_news(limit: int = 30) -> str:
    """Fetch Indian stock market news from ET, Moneycontrol, LiveMint, Business Standard."""
    out = []
    for src in ["LiveMint", "BusinessStandard", "ET_Markets", "ET_Stocks", "Moneycontrol_RSS", "HinduBusiness"]:
        out += _parse_feed(EXTRA_FEEDS[src], src, limit=10)
    return _ok(out[:limit])

@mcp.tool()
def get_global_market_news(limit: int = 30) -> str:
    """Fetch global market news from Bloomberg, CNBC, NYT, BBC, Yahoo Finance."""
    out = []
    for src in ["Bloomberg", "CNBC_Top", "NYT_Business", "BBC_Business", "YahooFinance"]:
        out += _parse_feed(EXTRA_FEEDS[src], src, limit=10)
    return _ok(out[:limit])

@mcp.tool()
def get_reuters_news(limit: int = 20) -> str:
    """Fetch Reuters news (via Google News RSS scoped to reuters.com)."""
    return _ok(fetch_reuters_news(limit=limit))

@mcp.tool()
def get_moneycontrol_news() -> str:
    """Scrape Moneycontrol markets homepage for latest Indian stock news."""
    return _ok(fetch_moneycontrol_html())

@mcp.tool()
def get_twitter_market_news(limit_per_account: int = 3) -> str:
    """Fetch latest tweets from 100+ official handles (RBI, SEBI, Fed, Treasury, market experts)."""
    return _ok(fetch_twitter_news(limit_per_account=limit_per_account))

@mcp.tool()
def get_crypto_news(limit: int = 20) -> str:
    """Latest cryptocurrency news from CoinTelegraph, CoinDesk, Reddit crypto."""
    out = []
    for src in ["CoinTelegraph", "CoinDesk", "Reddit_Crypto"]:
        out += _parse_feed(EXTRA_FEEDS[src], src, limit=10)
    return _ok(out[:limit])

@mcp.tool()
def get_tech_news(limit: int = 20) -> str:
    """Latest technology news from TechCrunch, The Verge."""
    out = _parse_feed(EXTRA_FEEDS["TechCrunch"], "TechCrunch", 15)
    out += _parse_feed(EXTRA_FEEDS["TheVerge"], "TheVerge", 15)
    return _ok(out[:limit])

@mcp.tool()
def get_breaking_news(category: str = "all") -> str:
    """Get breaking news. Category: 'india', 'global', 'crypto', 'tech', 'all'."""
    cat = category.lower()
    if cat == "india":    return get_india_market_news(15)
    if cat == "global":   return get_global_market_news(15)
    if cat == "crypto":   return get_crypto_news(15)
    if cat == "tech":     return get_tech_news(15)
    return get_high_impact_news(hours=24, limit=20)

# ===================================================================
# TOOL GROUP 2 — Topic-specific News (12)
# ===================================================================
@mcp.tool()
def get_rbi_news(limit: int = 15) -> str:
    """News about RBI policy, repo rate, monetary decisions."""
    return _ok(_google_news("RBI policy repo rate India", "IN", limit))

@mcp.tool()
def get_sebi_news(limit: int = 15) -> str:
    """News about SEBI regulations, circulars, enforcement."""
    return _ok(_google_news("SEBI India regulation", "IN", limit))

@mcp.tool()
def get_fed_news(limit: int = 15) -> str:
    """News about US Federal Reserve, FOMC, rate decisions."""
    return _ok(_google_news("Federal Reserve FOMC rate decision", "US", limit))

@mcp.tool()
def get_nifty_news(limit: int = 15) -> str:
    """News about Nifty 50 index movements and analysis."""
    return _ok(_google_news("Nifty 50 India stock market today", "IN", limit))

@mcp.tool()
def get_sensex_news(limit: int = 15) -> str:
    """News about Sensex BSE market moves."""
    return _ok(_google_news("Sensex BSE today", "IN", limit))

@mcp.tool()
def get_banknifty_news(limit: int = 15) -> str:
    """News about Bank Nifty, Indian banking sector."""
    return _ok(_google_news("Bank Nifty Indian banks", "IN", limit))

@mcp.tool()
def get_ipo_news(limit: int = 15) -> str:
    """Upcoming and recent IPO news in India."""
    return _ok(_google_news("India IPO listing subscription", "IN", limit))

@mcp.tool()
def get_earnings_news(limit: int = 15) -> str:
    """Latest corporate earnings / quarterly results news."""
    return _ok(_google_news("India quarterly results earnings", "IN", limit))

@mcp.tool()
def get_inflation_news(limit: int = 15) -> str:
    """CPI, WPI, inflation data and analysis."""
    return _ok(_google_news("inflation CPI India US", "IN", limit))

@mcp.tool()
def get_geopolitical_news(limit: int = 15) -> str:
    """War, sanctions, trade tensions affecting markets."""
    return _ok(_google_news("geopolitical conflict sanctions war market", "US", limit))

@mcp.tool()
def get_forex_news(limit: int = 15) -> str:
    """Foreign exchange / currency news (USD, INR, EUR)."""
    return _ok(_google_news("forex USD INR currency exchange rate", "IN", limit))

@mcp.tool()
def get_commodity_news(limit: int = 15) -> str:
    """Gold, silver, crude oil, commodity prices news."""
    return _ok(_google_news("gold crude oil commodity prices", "IN", limit))

# ===================================================================
# TOOL GROUP 3 — Search & Query (8)
# ===================================================================
@mcp.tool()
def search_news(query: str, region: str = "IN", limit: int = 20) -> str:
    """Search Google News for any query. Region: IN, US, GB, etc."""
    return _ok(_google_news(query, region, limit))

@mcp.tool()
def search_stock_news(symbol: str, limit: int = 15) -> str:
    """Search news for a specific stock symbol (e.g., RELIANCE, TCS, AAPL)."""
    return _ok(_google_news(f"{symbol} stock news", "IN", limit))

@mcp.tool()
def search_company_news(company: str, limit: int = 15) -> str:
    """Search news about a specific company."""
    return _ok(_google_news(company, "IN", limit))

@mcp.tool()
def search_google(query: str, num_results: int = 10) -> str:
    """General Google search via DuckDuckGo HTML fallback."""
    try:
        r = requests.get(
            f"https://html.duckduckgo.com/html/?q={quote_plus(query)}",
            headers=UA, timeout=15
        )
        soup = BeautifulSoup(r.text, "html.parser")
        results = []
        for a in soup.select("a.result__a")[:num_results]:
            results.append({"title": a.get_text(strip=True), "url": a.get("href", "")})
        return _ok(results)
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def get_news_by_source(source: str, limit: int = 20) -> str:
    """Get news from a specific source. Valid sources: LiveMint, BusinessStandard, ET_Markets, Bloomberg, CNBC_Top, BBC_Business, Reuters_Biz, etc."""
    if source not in EXTRA_FEEDS:
        return _ok({"error": f"Unknown source. Valid: {list(EXTRA_FEEDS.keys())}"})
    return _ok(_parse_feed(EXTRA_FEEDS[source], source, limit))

@mcp.tool()
def get_news_by_keyword(keyword: str, limit: int = 20) -> str:
    """Filter aggregated news by keyword (case-insensitive)."""
    news = fetch_news()
    kw = keyword.lower()
    filtered = [n for n in news if kw in (n.get("title", "") + n.get("summary", "")).lower()]
    return _ok(filtered[:limit])

@mcp.tool()
def get_news_by_sentiment(sentiment: str = "bullish", limit: int = 20) -> str:
    """Get news filtered by sentiment: bullish, bearish, or neutral."""
    news = fetch_news()
    filtered = [n for n in news if n.get("sentiment_label") == sentiment.lower()]
    return _ok(filtered[:limit])

@mcp.tool()
def get_trending_topics(limit: int = 10) -> str:
    """Extract most-mentioned keywords across recent news."""
    news = fetch_news()
    counter: Dict[str, int] = {}
    for n in news:
        text = (n.get("title", "") + " " + n.get("summary", "")).lower()
        for kw in KEYWORDS + HIGH_IMPACT:
            if kw in text:
                counter[kw] = counter.get(kw, 0) + 1
    top = sorted(counter.items(), key=lambda x: x[1], reverse=True)[:limit]
    return _ok([{"keyword": k, "mentions": v} for k, v in top])

# ===================================================================
# TOOL GROUP 4 — Web Scraping (10)
# ===================================================================
@mcp.tool()
def fetch_url_html(url: str) -> str:
    """Fetch raw HTML of any URL."""
    try:
        return _fetch_html(url)[:50000]
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def fetch_url_text(url: str) -> str:
    """Fetch readable text content of a page."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        for t in soup(["script", "style", "nav", "header", "footer"]):
            t.decompose()
        return soup.get_text(separator="\n", strip=True)[:30000]
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def extract_article(url: str) -> str:
    """Extract main article content (title, text, author) from a URL."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        title = soup.find("title").get_text(strip=True) if soup.find("title") else ""
        article = soup.find("article") or soup.find("main") or soup.body
        text = article.get_text(separator="\n", strip=True) if article else ""
        return _ok({"title": title, "url": url, "text": text[:15000]})
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def extract_links(url: str, external_only: bool = False) -> str:
    """Extract all hyperlinks from a page."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        host = urlparse(url).netloc
        links = []
        for a in soup.find_all("a", href=True):
            href = a["href"]
            is_ext = host not in href and href.startswith("http")
            if external_only and not is_ext:
                continue
            links.append({"text": a.get_text(strip=True)[:100], "url": href, "external": is_ext})
        return _ok(links[:200])
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def extract_images(url: str) -> str:
    """Extract all image URLs from a page."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        imgs = [{"src": i.get("src", ""), "alt": i.get("alt", "")} for i in soup.find_all("img")]
        return _ok(imgs[:100])
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def extract_tables(url: str) -> str:
    """Extract HTML tables from a page as structured data."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        out = []
        for table in soup.find_all("table")[:10]:
            rows = []
            for tr in table.find_all("tr"):
                cells = [td.get_text(strip=True) for td in tr.find_all(["td", "th"])]
                if cells:
                    rows.append(cells)
            if rows:
                out.append(rows)
        return _ok(out)
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def extract_metadata(url: str) -> str:
    """Extract meta tags, OpenGraph, Twitter cards from a page."""
    try:
        soup = BeautifulSoup(_fetch_html(url), "html.parser")
        meta = {}
        for m in soup.find_all("meta"):
            key = m.get("property") or m.get("name")
            if key and m.get("content"):
                meta[key] = m.get("content")
        return _ok({
            "title": soup.title.get_text(strip=True) if soup.title else "",
            "meta": meta,
        })
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def fetch_rss_feed(url: str, limit: int = 20) -> str:
    """Parse any RSS/Atom feed URL."""
    return _ok(_parse_feed(url, "CustomRSS", limit))

@mcp.tool()
def crawl_site(start_url: str, max_pages: int = 5) -> str:
    """Crawl a site starting from a URL following same-domain links."""
    try:
        visited = set()
        queue = [start_url]
        pages = []
        host = urlparse(start_url).netloc
        while queue and len(pages) < max_pages:
            u = queue.pop(0)
            if u in visited:
                continue
            visited.add(u)
            try:
                soup = BeautifulSoup(_fetch_html(u), "html.parser")
                pages.append({"url": u, "title": soup.title.get_text(strip=True) if soup.title else ""})
                for a in soup.find_all("a", href=True):
                    href = a["href"]
                    if href.startswith("/"):
                        href = f"https://{host}{href}"
                    if host in href and href not in visited:
                        queue.append(href)
            except Exception:
                continue
        return _ok(pages)
    except Exception as e:
        return _ok({"error": str(e)})

@mcp.tool()
def get_page_headers(url: str) -> str:
    """Inspect HTTP response headers of a URL (status, content-type, server)."""
    try:
        r = requests.head(url, headers=UA, timeout=10, allow_redirects=True)
        return _ok({"status": r.status_code, "final_url": r.url, "headers": dict(r.headers)})
    except Exception as e:
        return _ok({"error": str(e)})

# ===================================================================
# TOOL GROUP 5 — Analysis & Intelligence (8)
# ===================================================================
@mcp.tool()
def analyze_sentiment(text: str) -> str:
    """VADER sentiment analysis: returns compound, pos, neg, neu scores and label."""
    s = analyzer.polarity_scores(text)
    label = "bullish" if s["compound"] > 0.05 else "bearish" if s["compound"] < -0.05 else "neutral"
    return _ok({**s, "label": label})

@mcp.tool()
def score_news_impact(text: str) -> str:
    """Score a news headline/text for market impact using internal keyword model."""
    score = get_news_score(text)
    return _ok({"score": score, "impact": get_impact(score)})

@mcp.tool()
def analyze_bulk_sentiment(texts: List[str]) -> str:
    """Analyze sentiment for a list of texts at once."""
    out = []
    for t in texts:
        s = analyzer.polarity_scores(t)
        out.append({
            "text": t[:100],
            "compound": s["compound"],
            "label": "bullish" if s["compound"] > 0.05 else "bearish" if s["compound"] < -0.05 else "neutral",
        })
    return _ok(out)

@mcp.tool()
def get_market_mood(limit: int = 50) -> str:
    """Compute aggregate market mood from recent news: % bullish vs bearish vs neutral."""
    news = fetch_news()[:limit]
    counts = {"bullish": 0, "bearish": 0, "neutral": 0}
    for n in news:
        counts[n.get("sentiment_label", "neutral")] += 1
    total = sum(counts.values()) or 1
    return _ok({
        "sample_size": total,
        "bullish_pct": round(counts["bullish"]/total*100, 1),
        "bearish_pct": round(counts["bearish"]/total*100, 1),
        "neutral_pct": round(counts["neutral"]/total*100, 1),
        "mood": max(counts, key=counts.get),
    })

@mcp.tool()
def get_news_stats() -> str:
    """Statistics about the latest news batch: counts by source, impact, sentiment."""
    news = fetch_news()
    by_source: Dict[str, int] = {}
    by_impact: Dict[str, int] = {}
    by_sentiment: Dict[str, int] = {}
    for n in news:
        by_source[n.get("source", "?")] = by_source.get(n.get("source", "?"), 0) + 1
        by_impact[n.get("impact", "?")] = by_impact.get(n.get("impact", "?"), 0) + 1
        by_sentiment[n.get("sentiment_label", "?")] = by_sentiment.get(n.get("sentiment_label", "?"), 0) + 1
    return _ok({
        "total": len(news),
        "by_source": by_source,
        "by_impact": by_impact,
        "by_sentiment": by_sentiment,
    })

@mcp.tool()
def filter_news_by_impact(impact: str = "HIGH", limit: int = 30) -> str:
    """Filter aggregated news by impact level: HIGH, MEDIUM, LOW."""
    news = fetch_news()
    filtered = [n for n in news if n.get("impact") == impact.upper()]
    return _ok(filtered[:limit])

@mcp.tool()
def get_top_ranked_news(limit: int = 20) -> str:
    """Return news sorted by internal impact score (highest first)."""
    news = fetch_news()
    news.sort(key=lambda x: x.get("score", 0), reverse=True)
    return _ok(news[:limit])

@mcp.tool()
def compare_sources(topic: str) -> str:
    """Compare coverage of a topic across Reuters, Bloomberg, CNBC, ET."""
    out: Dict[str, List] = {}
    for src in ["Reuters_Biz", "Bloomberg", "CNBC_Top", "ET_Markets"]:
        items = _parse_feed(EXTRA_FEEDS[src], src, 30)
        matches = [i for i in items if topic.lower() in i.get("title", "").lower()]
        out[src] = matches[:5]
    return _ok(out)

# ===================================================================
# TOOL GROUP 6 — Utilities & Meta (5)
# ===================================================================
@mcp.tool()
def list_available_sources() -> str:
    """List every news source this server supports."""
    return _ok({
        "rss_feeds": list(EXTRA_FEEDS.keys()),
        "live_scrapers": ["Moneycontrol", "Reuters", "Twitter"],
        "search_engines": ["GoogleNews", "DuckDuckGo"],
    })

@mcp.tool()
def list_tools_summary() -> str:
    """List every tool this MCP server exposes, grouped by category."""
    return _ok({
        "core_aggregators": 10,
        "topic_specific": 12,
        "search_query": 8,
        "web_scraping": 10,
        "analysis": 8,
        "utilities": 5,
        "total": 53,
    })

@mcp.tool()
def health_check() -> str:
    """Server health check — returns uptime, Python version, available sources."""
    return _ok({
        "status": "ok",
        "time": datetime.now().isoformat(),
        "total_sources": len(EXTRA_FEEDS) + 3,
    })

@mcp.tool()
def get_server_info() -> str:
    """Server metadata, version, deployment info."""
    return _ok({
        "name": "advanced-scraper-news",
        "version": "1.0.0",
        "tools": 53,
        "transport": "streamable-http",
        "host": os.getenv("RENDER_EXTERNAL_URL", "local"),
    })

@mcp.tool()
def clear_news_cache() -> str:
    """Clear the in-memory seen-news cache to allow re-fetching duplicates."""
    from scraper import seen_news
    n = len(seen_news)
    seen_news.clear()
    return _ok({"cleared": n})

# ===================================================================
# RUN
# ===================================================================
if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    mcp.settings.host = "0.0.0.0"
    mcp.settings.port = port

    # Start background refresher thread — keeps 48-hour news cache fresh every 60s
    t = threading.Thread(target=_background_refresher, daemon=True)
    t.start()
    print(f"[startup] background news refresher started (60s interval, 48h window)")

    # Prime the cache once before accepting connections
    _refresh_live_cache(force=True)
    print(f"[startup] initial cache: {len(_live_cache['news'])} items")

    # SSE transport — Server-Sent Events for real-time streaming
    # Endpoint: /sse  (SSE handshake)  and  /messages/  (message POST)
    print(f"[startup] SSE MCP server listening on 0.0.0.0:{port}/sse")
    mcp.run(transport="sse")
