# GH_CommunityManager

**Growth Hub Trading Education — Community Automation Service**

An always-on Python service that automates Growth Hub's Discord community management and integrates with Whop's subscription platform. Handles scheduled content delivery, real-time webhook processing, and tier-gated automation.

## What It Does

- **Discord Scheduling** — Automated Trading Room reminders, content drops, and announcements posted through webhooks as Cody or Megan (no BOT tag)
- **Whop Integration** — Listens for membership events (new signups, cancellations, tier changes) and triggers automated responses
- **Onboarding Flows** — Welcome messages, role assignment, and getting-started sequences for new members
- **Churn Alerts** — Instant team notifications on cancellations or failed payments
- **Tier Sync** — Automatic Discord role updates when members upgrade/downgrade on Whop
- **Metrics** — Weekly membership digest posted to private team channel

## Tech Stack

- **Python 3.11+** with FastAPI + APScheduler
- **Discord Webhooks** for message delivery (persona-based, no bot required for posting)
- **Whop API + Webhooks** for subscription management
- **Railway.app** for hosting (auto-deploy on push)

## Quick Start

```bash
git clone https://github.com/XIIITrading/GH_CommunityManager.git
cd GH_CommunityManager
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env    # Fill in your keys
uvicorn main:app --reload --port 8080
```

## Deployment

Connected to Railway.app — auto-deploys on push to `main`.

```bash
git add .
git commit -m "description"
git push origin main
# Railway auto-deploys in ~30 seconds
```

## Documentation

- **[CLAUDE_CODE_DEV_SPEC.md](CLAUDE_CODE_DEV_SPEC.md)** — Full architecture and development specification
- **config/** — YAML configuration files for schedules, channels, tiers, and personas

## Architecture

```
Railway.app (single process)
├── FastAPI Server
│   └── /webhooks/whop ← Whop sends membership events
└── APScheduler
    └── Cron jobs → Discord webhook posts (as Cody/Megan)
```

---

*Growth Hub Trading Education | XIII Trading LLC*# GH_CommunityManager
