"""Stage 3: Zero-Duplicate Telegram Channel Auto-Publisher powered by new_today.json ($0)."""
import json
import os
import time
from pathlib import Path
import requests

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
MAX_POSTS = int(os.getenv("TELEGRAM_MAX_POSTS_PER_RUN", "10"))
FEED_PATH = Path(os.getenv("NEW_TODAY_JSON", "docs/data/new_today.json"))


def publish_new_opportunities() -> None:
    if not BOT_TOKEN or not CHAT_ID:
        print("[telegram] TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set; skipping.")
        return
    if not FEED_PATH.exists():
        print("[telegram] new_today.json not found; skipping.")
        return

    items = json.loads(FEED_PATH.read_text(encoding="utf-8"))
    top = [x for x in items if str(x.get("egypt_eligible", "")).lower() == "yes" or x.get("opportunity_score", 0) >= 85][:MAX_POSTS]
    api_url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    sent = 0
    for opp in top:
        msg = (
            f"🌍 *{opp.get('opportunity_name', 'Opportunity')}*\n"
            f"📂 Category: `{opp.get('category_l1', 'general')}` | 🎓 `{opp.get('education_level', 'open_any')}`\n"
            f"📍 Location: {opp.get('country', 'Global')} ({opp.get('delivery_mode', 'in_person')})\n"
            f"💰 Funding: {opp.get('funding', 'Varies')} | Fee: ${opp.get('fee_usd', 0)}\n"
            f"⏳ Deadline: {opp.get('deadline', 'Rolling')} | Score: {opp.get('opportunity_score', 80)}/100\n"
            f"🔗 Apply: {opp.get('official_url', '')}"
        )
        r = requests.post(api_url, json={"chat_id": CHAT_ID, "text": msg, "parse_mode": "Markdown", "disable_web_page_preview": True}, timeout=20)
        if r.status_code == 200:
            sent += 1
        time.sleep(0.6)
    print(f"[telegram] Published {sent}/{len(top)} opportunities to {CHAT_ID}")


if __name__ == "__main__":
    publish_new_opportunities()
