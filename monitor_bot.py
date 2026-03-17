"""
Real-Time Business Monitor & Telegram Alert Bot
=================================================
Monitors multiple data sources (websites, APIs, RSS feeds) for
user-defined conditions and sends instant Telegram alerts.

Use Cases:
- Stock/crypto price threshold alerts
- Competitor website change detection
- New job posting notifications
- Product restock alerts
- Currency exchange rate monitoring

Stack: Python 3.11 | FastAPI | APScheduler | Telegram Bot API | Redis
"""

import os
import json
import hashlib
import logging
from datetime import datetime
from typing import Optional, Any
from enum import Enum

import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from apscheduler.schedulers.background import BackgroundScheduler

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


# ── Configuration ──────────────────────────────────────────────────────────

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


# ── Models ─────────────────────────────────────────────────────────────────

class MonitorType(str, Enum):
    PRICE_THRESHOLD = "price_threshold"
    WEBSITE_CHANGE = "website_change"
    API_CONDITION = "api_condition"
    RSS_KEYWORD = "rss_keyword"
    STOCK_ALERT = "stock_alert"


class AlertPriority(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class Monitor(BaseModel):
    id: Optional[str] = None
    name: str
    type: MonitorType
    config: dict = Field(default_factory=dict)
    check_interval_seconds: int = 300
    chat_id: str = ""
    priority: AlertPriority = AlertPriority.MEDIUM
    enabled: bool = True
    created_at: str = Field(default_factory=lambda: datetime.utcnow().isoformat())

    class Config:
        json_schema_extra = {
            "examples": [
                {
                    "name": "BTC Above $100K",
                    "type": "price_threshold",
                    "config": {
                        "source_url": "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd",
                        "json_path": "bitcoin.usd",
                        "operator": "gt",
                        "threshold": 100000,
                    },
                    "check_interval_seconds": 60,
                    "chat_id": "123456789",
                    "priority": "critical",
                },
                {
                    "name": "Competitor Homepage Change",
                    "type": "website_change",
                    "config": {
                        "url": "https://competitor.com/pricing",
                        "selector": ".pricing-table",
                    },
                    "check_interval_seconds": 3600,
                    "chat_id": "123456789",
                    "priority": "high",
                },
            ]
        }


class AlertLog(BaseModel):
    monitor_id: str
    monitor_name: str
    triggered_at: str
    message: str
    priority: AlertPriority
    data: dict = Field(default_factory=dict)


# ── Telegram Service ───────────────────────────────────────────────────────

class TelegramService:
    PRIORITY_ICONS = {
        AlertPriority.LOW: "ℹ️",
        AlertPriority.MEDIUM: "⚠️",
        AlertPriority.HIGH: "🔴",
        AlertPriority.CRITICAL: "🚨",
    }

    def __init__(self, token: str):
        self.base_url = f"https://api.telegram.org/bot{token}"

    def send_alert(self, chat_id: str, monitor: Monitor, message: str, data: dict = None):
        icon = self.PRIORITY_ICONS.get(monitor.priority, "📢")
        text = (
            f"{icon} <b>{monitor.priority.value.upper()} ALERT</b>\n\n"
            f"<b>{monitor.name}</b>\n"
            f"{message}\n\n"
            f"⏰ {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}"
        )

        if data:
            details = "\n".join(f"  • {k}: {v}" for k, v in data.items())
            text += f"\n\n📋 Details:\n{details}"

        try:
            resp = requests.post(
                f"{self.base_url}/sendMessage",
                json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                timeout=10,
            )
            resp.raise_for_status()
            logger.info(f"Alert sent: {monitor.name}")
        except requests.RequestException as e:
            logger.error(f"Failed to send alert: {e}")

    def send_daily_digest(self, chat_id: str, alerts: list[AlertLog]):
        if not alerts:
            text = "📊 <b>Daily Digest</b>\n\n✅ No alerts triggered in the last 24 hours."
        else:
            lines = [
                f"📊 <b>Daily Digest</b>",
                f"📅 {datetime.utcnow().strftime('%Y-%m-%d')}",
                f"🔔 {len(alerts)} alerts triggered\n",
            ]
            for alert in alerts[:20]:
                icon = self.PRIORITY_ICONS.get(alert.priority, "📢")
                lines.append(f"{icon} <b>{alert.monitor_name}</b>")
                lines.append(f"   {alert.message[:80]}")
                lines.append("")
            text = "\n".join(lines)

        try:
            requests.post(
                f"{self.base_url}/sendMessage",
                json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                timeout=10,
            )
        except requests.RequestException as e:
            logger.error(f"Failed to send digest: {e}")


# ── Monitor Checks ─────────────────────────────────────────────────────────

class MonitorChecker:
    """Executes monitor checks based on type."""

    HEADERS = {"User-Agent": "MonitorBot/1.0"}

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)
        self._content_hashes: dict[str, str] = {}

    def check(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        """Returns (message, data) if alert should trigger, None otherwise."""
        handlers = {
            MonitorType.PRICE_THRESHOLD: self._check_price,
            MonitorType.WEBSITE_CHANGE: self._check_website,
            MonitorType.API_CONDITION: self._check_api,
            MonitorType.RSS_KEYWORD: self._check_rss,
            MonitorType.STOCK_ALERT: self._check_stock,
        }
        handler = handlers.get(monitor.type)
        if not handler:
            logger.error(f"Unknown monitor type: {monitor.type}")
            return None

        try:
            return handler(monitor)
        except Exception as e:
            logger.error(f"Check failed for {monitor.name}: {e}")
            return None

    def _check_price(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        config = monitor.config
        resp = self.session.get(config["source_url"], timeout=15)
        resp.raise_for_status()
        data = resp.json()

        value = data
        for key in config["json_path"].split("."):
            value = value[key] if isinstance(value, dict) else value[int(key)]

        value = float(value)
        threshold = float(config["threshold"])
        op = config["operator"]

        triggered = (
            (op == "gt" and value > threshold)
            or (op == "lt" and value < threshold)
            or (op == "gte" and value >= threshold)
            or (op == "lte" and value <= threshold)
        )

        if triggered:
            return (
                f"Price {op} threshold: {value:.2f} (threshold: {threshold:.2f})",
                {"current_value": value, "threshold": threshold, "operator": op},
            )
        return None

    def _check_website(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        config = monitor.config
        resp = self.session.get(config["url"], timeout=15)
        resp.raise_for_status()

        from bs4 import BeautifulSoup
        soup = BeautifulSoup(resp.text, "html.parser")

        if "selector" in config:
            element = soup.select_one(config["selector"])
            content = element.get_text(strip=True) if element else ""
        else:
            content = soup.get_text(strip=True)[:5000]

        content_hash = hashlib.md5(content.encode()).hexdigest()
        key = f"site:{monitor.id}"

        if key in self._content_hashes:
            if self._content_hashes[key] != content_hash:
                self._content_hashes[key] = content_hash
                return (
                    f"Website content changed: {config['url']}",
                    {"url": config["url"], "hash": content_hash},
                )
        else:
            self._content_hashes[key] = content_hash
        return None

    def _check_api(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        config = monitor.config
        resp = self.session.get(config["endpoint"], timeout=15)
        data = resp.json()

        value = data
        for key in config["json_path"].split("."):
            value = value[key] if isinstance(value, dict) else value[int(key)]

        expected = config.get("expected_value")
        if expected is not None and str(value) != str(expected):
            return (
                f"API value mismatch: got {value}, expected {expected}",
                {"endpoint": config["endpoint"], "actual": value, "expected": expected},
            )
        return None

    def _check_rss(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        # Simplified RSS check
        config = monitor.config
        resp = self.session.get(config["feed_url"], timeout=15)
        keywords = [k.lower() for k in config.get("keywords", [])]

        from bs4 import BeautifulSoup
        soup = BeautifulSoup(resp.text, "xml")
        items = soup.find_all("item")[:10]

        matches = []
        for item in items:
            title = (item.title.text if item.title else "").lower()
            if any(kw in title for kw in keywords):
                matches.append(item.title.text if item.title else "")

        if matches:
            return (
                f"Found {len(matches)} matching RSS items",
                {"matches": matches[:5]},
            )
        return None

    def _check_stock(self, monitor: Monitor) -> Optional[tuple[str, dict]]:
        # Template for stock price checks via API
        return self._check_price(monitor)


# ── FastAPI Application ────────────────────────────────────────────────────

app = FastAPI(title="Business Monitor Bot", version="1.0.0")
telegram = TelegramService(TELEGRAM_TOKEN)
checker = MonitorChecker()
scheduler = BackgroundScheduler()

monitors_db: dict[str, Monitor] = {}
alert_history: list[AlertLog] = []


def run_check(monitor_id: str):
    monitor = monitors_db.get(monitor_id)
    if not monitor or not monitor.enabled:
        return

    result = checker.check(monitor)
    if result:
        message, data = result
        telegram.send_alert(monitor.chat_id, monitor, message, data)
        alert_history.append(
            AlertLog(
                monitor_id=monitor_id,
                monitor_name=monitor.name,
                triggered_at=datetime.utcnow().isoformat(),
                message=message,
                priority=monitor.priority,
                data=data,
            )
        )


@app.on_event("startup")
async def startup():
    scheduler.start()
    logger.info("Scheduler started")


@app.on_event("shutdown")
async def shutdown():
    scheduler.shutdown()


@app.post("/monitors", response_model=Monitor)
async def create_monitor(monitor: Monitor):
    monitor.id = hashlib.md5(f"{monitor.name}:{datetime.utcnow().isoformat()}".encode()).hexdigest()[:12]
    monitors_db[monitor.id] = monitor

    scheduler.add_job(
        run_check,
        "interval",
        seconds=monitor.check_interval_seconds,
        args=[monitor.id],
        id=monitor.id,
        replace_existing=True,
    )
    logger.info(f"Monitor created: {monitor.name} (every {monitor.check_interval_seconds}s)")
    return monitor


@app.get("/monitors")
async def list_monitors():
    return list(monitors_db.values())


@app.delete("/monitors/{monitor_id}")
async def delete_monitor(monitor_id: str):
    if monitor_id not in monitors_db:
        raise HTTPException(status_code=404, detail="Monitor not found")
    scheduler.remove_job(monitor_id, jobstore="default")
    del monitors_db[monitor_id]
    return {"status": "deleted"}


@app.get("/alerts")
async def get_alerts(limit: int = 50):
    return alert_history[-limit:]


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "active_monitors": len([m for m in monitors_db.values() if m.enabled]),
        "total_alerts": len(alert_history),
        "scheduler_running": scheduler.running,
    }
