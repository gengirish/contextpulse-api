import os
import asyncpg
import httpx
import json
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Any
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="ContextPulse API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = os.getenv("DATABASE_URL", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")


def get_clean_db_url():
    url = DATABASE_URL
    if "?sslmode=require" in url:
        url = url.replace("?sslmode=require", "")
    return url


async def get_db():
    url = get_clean_db_url()
    conn = await asyncpg.connect(url, ssl="require")
    return conn


async def init_db():
    conn = await get_db()
    try:
        await conn.execute("""
            CREATE SCHEMA IF NOT EXISTS contextpulse;
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS contextpulse.agent_runs (
              id SERIAL PRIMARY KEY,
              agent_name VARCHAR(200) NOT NULL,
              workflow VARCHAR(200),
              model VARCHAR(100),
              tokens_in INTEGER DEFAULT 0,
              tokens_out INTEGER DEFAULT 0,
              cost_usd NUMERIC(10,6) DEFAULT 0,
              latency_ms INTEGER DEFAULT 0,
              status VARCHAR(50) DEFAULT 'success',
              error_message TEXT,
              metadata JSONB,
              created_at TIMESTAMP DEFAULT NOW()
            );
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS contextpulse.cost_alerts (
              id SERIAL PRIMARY KEY,
              name VARCHAR(200) NOT NULL,
              threshold_usd NUMERIC(10,2),
              period VARCHAR(50) DEFAULT 'daily',
              current_spend NUMERIC(10,4) DEFAULT 0,
              status VARCHAR(50) DEFAULT 'ok',
              created_at TIMESTAMP DEFAULT NOW()
            );
        """)
        # Check if seed data already exists
        count = await conn.fetchval("SELECT COUNT(*) FROM contextpulse.agent_runs")
        if count == 0:
            await seed_data(conn)
    finally:
        await conn.close()


async def seed_data(conn):
    sample_runs = [
        {"agent_name": "ResumeParser", "workflow": "resume-screener", "model": "gpt-4o", "tokens_in": 2847, "tokens_out": 412, "cost_usd": 0.016295, "latency_ms": 2341, "status": "success", "error_message": None},
        {"agent_name": "EmailAgent", "workflow": "email-drafter", "model": "claude-3-5-sonnet", "tokens_in": 1203, "tokens_out": 287, "cost_usd": 0.005960, "latency_ms": 1876, "status": "success", "error_message": None},
        {"agent_name": "DataExtractBot", "workflow": "data-extractor", "model": "gemini-2.0-flash", "tokens_in": 4521, "tokens_out": 834, "cost_usd": 0.000535, "latency_ms": 987, "status": "success", "error_message": None},
        {"agent_name": "SupportCopilot", "workflow": "support-bot", "model": "gpt-4o-mini", "tokens_in": 892, "tokens_out": 156, "cost_usd": 0.000629, "latency_ms": 743, "status": "success", "error_message": None},
        {"agent_name": "CodeReviewer", "workflow": "code-reviewer", "model": "claude-3-5-sonnet", "tokens_in": 3412, "tokens_out": 678, "cost_usd": 0.016360, "latency_ms": 3102, "status": "success", "error_message": None},
        {"agent_name": "ResumeParser", "workflow": "resume-screener", "model": "gpt-4o", "tokens_in": 3201, "tokens_out": 489, "cost_usd": 0.018450, "latency_ms": 2567, "status": "success", "error_message": None},
        {"agent_name": "SummaryAgent", "workflow": "data-extractor", "model": "gemini-2.0-flash", "tokens_in": 6234, "tokens_out": 1023, "cost_usd": 0.000726, "latency_ms": 1234, "status": "success", "error_message": None},
        {"agent_name": "EmailAgent", "workflow": "email-drafter", "model": "gpt-4o-mini", "tokens_in": 987, "tokens_out": 203, "cost_usd": 0.000713, "latency_ms": 654, "status": "success", "error_message": None},
        {"agent_name": "DataExtractBot", "workflow": "data-extractor", "model": "gpt-4o", "tokens_in": 5123, "tokens_out": 901, "cost_usd": 0.030120, "latency_ms": 4201, "status": "failed", "error_message": "Rate limit exceeded"},
        {"agent_name": "SupportCopilot", "workflow": "support-bot", "model": "claude-3-haiku", "tokens_in": 734, "tokens_out": 124, "cost_usd": 0.000257, "latency_ms": 512, "status": "success", "error_message": None},
        {"agent_name": "CodeReviewer", "workflow": "code-reviewer", "model": "gemini-2.0-flash", "tokens_in": 2891, "tokens_out": 567, "cost_usd": 0.000346, "latency_ms": 891, "status": "success", "error_message": None},
        {"agent_name": "ResumeParser", "workflow": "resume-screener", "model": "claude-3-haiku", "tokens_in": 2134, "tokens_out": 312, "cost_usd": 0.000733, "latency_ms": 876, "status": "success", "error_message": None},
        {"agent_name": "SummaryAgent", "workflow": "email-drafter", "model": "gpt-4o-mini", "tokens_in": 1456, "tokens_out": 289, "cost_usd": 0.001047, "latency_ms": 923, "status": "success", "error_message": None},
        {"agent_name": "DataExtractBot", "workflow": "data-extractor", "model": "claude-3-5-sonnet", "tokens_in": 3789, "tokens_out": 712, "cost_usd": 0.018004, "latency_ms": 2789, "status": "timeout", "error_message": "Request timed out after 30s"},
        {"agent_name": "SupportCopilot", "workflow": "support-bot", "model": "gemini-2.0-flash", "tokens_in": 567, "tokens_out": 98, "cost_usd": 0.000066, "latency_ms": 423, "status": "success", "error_message": None},
    ]

    for i, run in enumerate(sample_runs):
        # Spread over last 14 days
        days_ago = i % 14
        await conn.execute("""
            INSERT INTO contextpulse.agent_runs
            (agent_name, workflow, model, tokens_in, tokens_out, cost_usd, latency_ms, status, error_message, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW() - ($10 || ' days')::interval)
        """, run["agent_name"], run["workflow"], run["model"],
            run["tokens_in"], run["tokens_out"], run["cost_usd"],
            run["latency_ms"], run["status"], run["error_message"], str(days_ago))

    sample_alerts = [
        {"name": "Daily GPT-4o Budget", "threshold_usd": 1.00, "period": "daily", "current_spend": 0.65, "status": "warning"},
        {"name": "Monthly Total Budget", "threshold_usd": 50.00, "period": "monthly", "current_spend": 12.34, "status": "ok"},
        {"name": "Data Extractor Workflow", "threshold_usd": 0.50, "period": "daily", "current_spend": 0.63, "status": "breached"},
    ]
    for alert in sample_alerts:
        await conn.execute("""
            INSERT INTO contextpulse.cost_alerts (name, threshold_usd, period, current_spend, status)
            VALUES ($1, $2, $3, $4, $5)
        """, alert["name"], alert["threshold_usd"], alert["period"], alert["current_spend"], alert["status"])


@app.on_event("startup")
async def startup_event():
    await init_db()


@app.get("/health")
async def health():
    return {"status": "ok", "service": "contextpulse-api", "version": "1.0.0"}


# Models
class AgentRunCreate(BaseModel):
    agent_name: str
    workflow: Optional[str] = None
    model: Optional[str] = None
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0
    latency_ms: int = 0
    status: str = "success"
    error_message: Optional[str] = None
    metadata: Optional[dict] = None


class AlertCreate(BaseModel):
    name: str
    threshold_usd: float
    period: str = "daily"
    current_spend: float = 0.0
    status: str = "ok"


class OptimizeRequest(BaseModel):
    pass


@app.get("/api/runs")
async def list_runs():
    conn = await get_db()
    try:
        rows = await conn.fetch("""
            SELECT id, agent_name, workflow, model, tokens_in, tokens_out,
                   cost_usd, latency_ms, status, error_message, metadata, created_at
            FROM contextpulse.agent_runs
            ORDER BY created_at DESC
            LIMIT 100
        """)
        runs = []
        for r in rows:
            runs.append({
                "id": r["id"],
                "agent_name": r["agent_name"],
                "workflow": r["workflow"],
                "model": r["model"],
                "tokens_in": r["tokens_in"],
                "tokens_out": r["tokens_out"],
                "cost_usd": float(r["cost_usd"]) if r["cost_usd"] else 0.0,
                "latency_ms": r["latency_ms"],
                "status": r["status"],
                "error_message": r["error_message"],
                "metadata": r["metadata"],
                "created_at": r["created_at"].isoformat() if r["created_at"] else None,
            })

        # Summary stats
        total_runs = len(runs)
        total_cost = sum(r["cost_usd"] for r in runs)
        avg_latency = sum(r["latency_ms"] for r in runs) / total_runs if total_runs > 0 else 0
        success_count = sum(1 for r in runs if r["status"] == "success")
        success_rate = (success_count / total_runs * 100) if total_runs > 0 else 0

        return {
            "runs": runs,
            "summary": {
                "total_runs": total_runs,
                "total_cost_usd": round(total_cost, 6),
                "avg_latency_ms": round(avg_latency, 0),
                "success_rate": round(success_rate, 1),
            }
        }
    finally:
        await conn.close()


@app.post("/api/runs")
async def create_run(run: AgentRunCreate):
    conn = await get_db()
    try:
        row = await conn.fetchrow("""
            INSERT INTO contextpulse.agent_runs
            (agent_name, workflow, model, tokens_in, tokens_out, cost_usd, latency_ms, status, error_message, metadata)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            RETURNING id, created_at
        """, run.agent_name, run.workflow, run.model, run.tokens_in, run.tokens_out,
            run.cost_usd, run.latency_ms, run.status, run.error_message,
            json.dumps(run.metadata) if run.metadata else None)
        return {"id": row["id"], "created_at": row["created_at"].isoformat(), "status": "created"}
    finally:
        await conn.close()


@app.get("/api/runs/stats")
async def get_stats():
    conn = await get_db()
    try:
        total = await conn.fetchrow("""
            SELECT COUNT(*) as total_runs,
                   COALESCE(SUM(cost_usd), 0) as total_cost,
                   COALESCE(AVG(latency_ms), 0) as avg_latency,
                   COUNT(*) FILTER (WHERE status = 'failed') as failed_runs
            FROM contextpulse.agent_runs
        """)

        top_models = await conn.fetch("""
            SELECT model, COUNT(*) as run_count, SUM(cost_usd) as total_cost
            FROM contextpulse.agent_runs
            WHERE model IS NOT NULL
            GROUP BY model
            ORDER BY total_cost DESC
            LIMIT 5
        """)

        by_workflow = await conn.fetch("""
            SELECT workflow, COUNT(*) as run_count, SUM(cost_usd) as total_cost,
                   AVG(cost_usd) as avg_cost,
                   COUNT(*) FILTER (WHERE status = 'success') * 100.0 / COUNT(*) as success_rate
            FROM contextpulse.agent_runs
            WHERE workflow IS NOT NULL
            GROUP BY workflow
            ORDER BY total_cost DESC
        """)

        return {
            "total_runs": total["total_runs"],
            "total_cost_usd": float(total["total_cost"]),
            "avg_latency_ms": float(total["avg_latency"]),
            "failed_runs": total["failed_runs"],
            "top_models": [
                {"model": r["model"], "run_count": r["run_count"], "total_cost": float(r["total_cost"])}
                for r in top_models
            ],
            "by_workflow": [
                {
                    "workflow": r["workflow"],
                    "run_count": r["run_count"],
                    "total_cost": float(r["total_cost"]),
                    "avg_cost": float(r["avg_cost"]),
                    "success_rate": float(r["success_rate"]),
                }
                for r in by_workflow
            ],
        }
    finally:
        await conn.close()


@app.get("/api/alerts")
async def list_alerts():
    conn = await get_db()
    try:
        rows = await conn.fetch("""
            SELECT id, name, threshold_usd, period, current_spend, status, created_at
            FROM contextpulse.cost_alerts
            ORDER BY created_at DESC
        """)
        return [
            {
                "id": r["id"],
                "name": r["name"],
                "threshold_usd": float(r["threshold_usd"]),
                "period": r["period"],
                "current_spend": float(r["current_spend"]),
                "status": r["status"],
                "created_at": r["created_at"].isoformat(),
            }
            for r in rows
        ]
    finally:
        await conn.close()


@app.post("/api/alerts")
async def create_alert(alert: AlertCreate):
    conn = await get_db()
    try:
        row = await conn.fetchrow("""
            INSERT INTO contextpulse.cost_alerts (name, threshold_usd, period, current_spend, status)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, created_at
        """, alert.name, alert.threshold_usd, alert.period, alert.current_spend, alert.status)
        return {"id": row["id"], "created_at": row["created_at"].isoformat(), "status": "created"}
    finally:
        await conn.close()


@app.get("/api/workflows")
async def list_workflows():
    conn = await get_db()
    try:
        workflows = await conn.fetch("""
            SELECT workflow, COUNT(*) as total_runs,
                   SUM(cost_usd) as total_cost,
                   AVG(cost_usd) as avg_cost,
                   COUNT(*) FILTER (WHERE status = 'success') * 100.0 / COUNT(*) as success_rate,
                   MAX(created_at) as last_run
            FROM contextpulse.agent_runs
            WHERE workflow IS NOT NULL
            GROUP BY workflow
            ORDER BY total_cost DESC
        """)

        result = []
        for w in workflows:
            runs = await conn.fetch("""
                SELECT id, agent_name, model, tokens_in, tokens_out, cost_usd, latency_ms, status, created_at
                FROM contextpulse.agent_runs
                WHERE workflow = $1
                ORDER BY created_at DESC
                LIMIT 10
            """, w["workflow"])
            result.append({
                "workflow": w["workflow"],
                "total_runs": w["total_runs"],
                "total_cost": float(w["total_cost"]),
                "avg_cost": float(w["avg_cost"]),
                "success_rate": float(w["success_rate"]),
                "last_run": w["last_run"].isoformat() if w["last_run"] else None,
                "recent_runs": [
                    {
                        "id": r["id"],
                        "agent_name": r["agent_name"],
                        "model": r["model"],
                        "tokens_in": r["tokens_in"],
                        "tokens_out": r["tokens_out"],
                        "cost_usd": float(r["cost_usd"]),
                        "latency_ms": r["latency_ms"],
                        "status": r["status"],
                        "created_at": r["created_at"].isoformat(),
                    }
                    for r in runs
                ]
            })
        return result
    finally:
        await conn.close()


async def get_optimization_suggestions(runs_summary: dict) -> dict:
    prompt = f"""You are an AI cost optimization expert. Analyze these LLM usage patterns and suggest how to reduce costs:

Usage Summary:
- Total runs: {runs_summary.get('total_runs')}
- Total cost: ${runs_summary.get('total_cost_usd')}
- Most expensive model: {runs_summary.get('top_model')}
- Most expensive workflow: {runs_summary.get('top_workflow')}
- Failed runs: {runs_summary.get('failed_runs')}

Return JSON with exactly this structure:
{{
  "potential_savings_pct": 45,
  "suggestions": [
    {{
      "title": "Switch resume-screener to Gemini 2.0 Flash",
      "impact": "high",
      "savings_estimate": "$0.018 per run",
      "detail": "GPT-4o costs 50x more than Gemini 2.0 Flash for similar quality on structured extraction tasks."
    }},
    {{
      "title": "Add response caching for support-bot",
      "impact": "medium",
      "savings_estimate": "30% cost reduction",
      "detail": "Common support questions repeat. Cache responses to avoid redundant API calls."
    }},
    {{
      "title": "Reduce token context in code-reviewer",
      "impact": "medium",
      "savings_estimate": "$0.008 per run",
      "detail": "Trim system prompts and use targeted code snippets instead of full file contents."
    }}
  ]
}}"""

    # Try Gemini first
    if GEMINI_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                resp = await client.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={GEMINI_API_KEY}",
                    json={
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"}
                    }
                )
                if resp.status_code == 200:
                    data = resp.json()
                    text = data["candidates"][0]["content"]["parts"][0]["text"]
                    return json.loads(text)
        except Exception:
            pass

    # Try OpenRouter
    if OPENROUTER_API_KEY:
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                resp = await client.post(
                    "https://openrouter.ai/api/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {OPENROUTER_API_KEY}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": "google/gemini-2.0-flash-001",
                        "messages": [{"role": "user", "content": prompt}],
                        "response_format": {"type": "json_object"},
                    }
                )
                if resp.status_code == 200:
                    data = resp.json()
                    text = data["choices"][0]["message"]["content"]
                    return json.loads(text)
        except Exception:
            pass

    # Mock fallback
    return {
        "potential_savings_pct": 45,
        "suggestions": [
            {
                "title": "Switch resume-screener to Gemini 2.0 Flash",
                "impact": "high",
                "savings_estimate": "$0.018 per run",
                "detail": "GPT-4o costs 50x more than Gemini 2.0 Flash for similar quality on structured extraction tasks."
            },
            {
                "title": "Add response caching for support-bot",
                "impact": "medium",
                "savings_estimate": "30% cost reduction",
                "detail": "Common support questions repeat. Cache responses to avoid redundant API calls."
            },
            {
                "title": "Reduce token context in code-reviewer",
                "impact": "medium",
                "savings_estimate": "$0.008 per run",
                "detail": "Trim system prompts and use targeted code snippets instead of full file contents."
            }
        ]
    }


@app.post("/api/optimize")
async def optimize():
    conn = await get_db()
    try:
        stats = await conn.fetchrow("""
            SELECT COUNT(*) as total_runs,
                   COALESCE(SUM(cost_usd), 0) as total_cost_usd,
                   COUNT(*) FILTER (WHERE status = 'failed' OR status = 'timeout') as failed_runs
            FROM contextpulse.agent_runs
        """)

        top_model_row = await conn.fetchrow("""
            SELECT model FROM contextpulse.agent_runs
            WHERE model IS NOT NULL
            GROUP BY model
            ORDER BY SUM(cost_usd) DESC
            LIMIT 1
        """)

        top_workflow_row = await conn.fetchrow("""
            SELECT workflow FROM contextpulse.agent_runs
            WHERE workflow IS NOT NULL
            GROUP BY workflow
            ORDER BY SUM(cost_usd) DESC
            LIMIT 1
        """)

        runs_summary = {
            "total_runs": stats["total_runs"],
            "total_cost_usd": float(stats["total_cost_usd"]),
            "failed_runs": stats["failed_runs"],
            "top_model": top_model_row["model"] if top_model_row else "unknown",
            "top_workflow": top_workflow_row["workflow"] if top_workflow_row else "unknown",
        }

        suggestions = await get_optimization_suggestions(runs_summary)
        return suggestions
    finally:
        await conn.close()
