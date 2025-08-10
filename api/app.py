from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import asyncio
import datetime
from zoneinfo import ZoneInfo
from typing import Optional, Set
import re
from sqlalchemy import text

from nhl_moneypuck_pipeline_v2 import (
    main as pipeline_main,
    PipelineScheduler,
    DBConnector,
    PredictionRepository,
    Config,
    MoneyPuckScraper,
)

app = FastAPI(title="NHL MoneyPuck Pipeline API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"]
    ,allow_headers=["*"]
)

# Static UI
app.mount("/static", StaticFiles(directory="api/static"), name="static")

_scheduler: Optional[PipelineScheduler] = None
_backfill_state = {
    "running": False,
    "started_at": None,
    "finished_at": None,
    "months": None,
    "total_days": 0,
    "processed_days": 0,
    "last_date": None,
    "inserted_or_updated": 0,
    "error": None,
}

class ScheduleConfig(BaseModel):
    enable: bool
    interval_minutes: Optional[int] = None
    start_hour: Optional[int] = None
    end_hour: Optional[int] = None

class BackfillRequest(BaseModel):
    months: int = 10

class BuildCombinedRequest(BaseModel):
    start: Optional[str] = None  # YYYYMMDD
    end: Optional[str] = None    # YYYYMMDD

@app.get("/", response_class=HTMLResponse)
async def root():
    return FileResponse("api/static/index.html")

@app.post("/run")
async def run_pipeline_now():
    try:
        # Run in thread to avoid blocking loop
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(None, pipeline_main)
        return {"status": result}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/migrate/phase")
async def migrate_phase():
    try:
        db = DBConnector()
        repo = PredictionRepository(db)
        repo.migrate_schema()
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

async def _run_backfill(months: int):
    global _backfill_state
    try:
        _backfill_state.update({
            "running": True,
            "started_at": datetime.datetime.now(ZoneInfo(Config.TIMEZONE)).isoformat(),
            "finished_at": None,
            "months": months,
            "total_days": 0,
            "processed_days": 0,
            "last_date": None,
            "inserted_or_updated": 0,
            "error": None,
        })
        db = DBConnector()
        repo = PredictionRepository(db)
        scraper = MoneyPuckScraper()
        today = datetime.date.today()
        total_days = months * 30
        _backfill_state["total_days"] = total_days
        cur = today
        for i in range(total_days):
            d = cur.strftime('%Y%m%d')
            _backfill_state["last_date"] = d
            try:
                df = scraper.fetch_predictions(d)
                if not df.empty:
                    finals = df[df['Phase'] == 'final']
                    if not finals.empty:
                        _backfill_state["inserted_or_updated"] += PredictionRepository(db).upsert_final_games(finals)
            except Exception as e:
                _backfill_state["error"] = str(e)
            finally:
                _backfill_state["processed_days"] = i + 1
                cur -= datetime.timedelta(days=1)
        _backfill_state["finished_at"] = datetime.datetime.now(ZoneInfo(Config.TIMEZONE)).isoformat()
    finally:
        _backfill_state["running"] = False

@app.post("/backfill/finals")
async def backfill_finals(req: BackfillRequest):
    global _backfill_state
    if _backfill_state.get("running"):
        raise HTTPException(status_code=409, detail="backfill already running")
    months = max(1, min(int(req.months), 24))
    loop = asyncio.get_event_loop()
    loop.create_task(_run_backfill(months))
    return {"status": "started", "months": months}

@app.get("/backfill/status")
async def backfill_status():
    return _backfill_state

@app.post("/build/combined")
async def build_combined(req: BuildCombinedRequest):
    try:
        db = DBConnector()
        repo = PredictionRepository(db)
        if not req.start and not req.end:
            raise HTTPException(status_code=400, detail="provide start and end YYYYMMDD")
        start = datetime.datetime.strptime(req.start, "%Y%m%d").date()
        end = datetime.datetime.strptime(req.end, "%Y%m%d").date()
        if start > end:
            start, end = end, start
        cur = start
        total = 0
        while cur <= end:
            total += repo.upsert_pregame_final_by_date(cur.strftime('%Y%m%d'))
            cur += datetime.timedelta(days=1)
        return {"status": "ok", "rows": total, "start": req.start, "end": req.end}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/build/combined/last_months")
async def build_combined_last_months(months: int = 10):
    try:
        months = max(1, min(int(months), 24))
        today = datetime.date.today()
        start = today - datetime.timedelta(days=months * 30)
        return await build_combined(BuildCombinedRequest(start=start.strftime('%Y%m%d'), end=today.strftime('%Y%m%d')))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/analytics/pregame_summary")
async def analytics_pregame_summary(start: Optional[str] = None, end: Optional[str] = None):
    try:
        db = DBConnector()
        engine = db.get_engine()
        with engine.connect() as conn:
            if not start or not end:
                bounds = conn.execute(text("SELECT MIN(SourceDate), MAX(SourceDate) FROM moneypuck_pregame_final")).first()
                if not bounds or not bounds[0]:
                    return {"overall": {"total": 0, "correct": 0, "accuracy": None}, "by_date": [], "by_bucket": []}
                start = start or bounds[0]
                end = end or bounds[1]
            # overall
            overall_sql = text(
                """
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN (Team_1_Pregame >= Team_2_Pregame AND Team_1_Score > Team_2_Score)
                                 OR (Team_2_Pregame >  Team_1_Pregame AND Team_2_Score > Team_1_Score)
                                THEN 1 ELSE 0 END) AS correct
                FROM moneypuck_pregame_final
                WHERE SourceDate BETWEEN :s AND :e
                """
            )
            total, correct = conn.execute(overall_sql, {"s": start, "e": end}).first()
            # by_date
            by_date_sql = text(
                """
                SELECT SourceDate as d,
                       COUNT(*) AS total,
                       SUM(CASE WHEN (Team_1_Pregame >= Team_2_Pregame AND Team_1_Score > Team_2_Score)
                                 OR (Team_2_Pregame >  Team_1_Pregame AND Team_2_Score > Team_1_Score)
                                THEN 1 ELSE 0 END) AS correct
                FROM moneypuck_pregame_final
                WHERE SourceDate BETWEEN :s AND :e
                GROUP BY SourceDate
                ORDER BY SourceDate
                """
            )
            by_date = [dict(r) for r in conn.execute(by_date_sql, {"s": start, "e": end}).mappings().all()]
            for r in by_date:
                r["accuracy"] = (float(r["correct"])/float(r["total"])) if r["total"] else None
            # by probability bucket (deciles)
            by_bucket_sql = text(
                """
                SELECT FLOOR(GREATEST(Team_1_Pregame, Team_2_Pregame)/10)*10 AS bucket,
                       COUNT(*) AS total,
                       SUM(CASE WHEN (Team_1_Pregame >= Team_2_Pregame AND Team_1_Score > Team_2_Score)
                                 OR (Team_2_Pregame >  Team_1_Pregame AND Team_2_Score > Team_1_Score)
                                THEN 1 ELSE 0 END) AS correct
                FROM moneypuck_pregame_final
                WHERE SourceDate BETWEEN :s AND :e
                GROUP BY bucket
                ORDER BY bucket
                """
            )
            by_bucket = [dict(r) for r in conn.execute(by_bucket_sql, {"s": start, "e": end}).mappings().all()]
            for r in by_bucket:
                r["accuracy"] = (float(r["correct"])/float(r["total"])) if r["total"] else None
        accuracy = (float(correct)/float(total)) if total else None
        return {"range": {"start": start, "end": end}, "overall": {"total": int(total), "correct": int(correct), "accuracy": accuracy}, "by_date": by_date, "by_bucket": by_bucket}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/analytics/bankroll")
async def analytics_bankroll(stake: float = 100.0, payout: float = 150.0, start: Optional[str] = None, end: Optional[str] = None):
    try:
        if payout <= 0 or stake <= 0:
            raise HTTPException(status_code=400, detail="stake and payout must be positive")
        db = DBConnector()
        engine = db.get_engine()
        with engine.connect() as conn:
            if not start or not end:
                bounds = conn.execute(text("SELECT MIN(SourceDate), MAX(SourceDate) FROM moneypuck_pregame_final")).first()
                if not bounds or not bounds[0]:
                    return {"series": [], "final": 0, "roi": None}
                start = start or bounds[0]
                end = end or bounds[1]
            # daily net based on simple rule
            daily_sql = text(
                """
                SELECT SourceDate AS d,
                       SUM(CASE WHEN (Team_1_Pregame >= Team_2_Pregame AND Team_1_Score > Team_2_Score)
                                 OR (Team_2_Pregame >  Team_1_Pregame AND Team_2_Score > Team_1_Score)
                                THEN :payout - :stake ELSE -:stake END) AS net,
                       COUNT(*) AS games
                FROM moneypuck_pregame_final
                WHERE SourceDate BETWEEN :s AND :e
                GROUP BY SourceDate
                ORDER BY SourceDate
                """
            )
            rows = [dict(r) for r in conn.execute(daily_sql, {"s": start, "e": end, "stake": stake, "payout": payout}).mappings().all()]
        series = []
        cum = 0.0
        total_bet = 0.0
        for r in rows:
            cum += float(r["net"] or 0.0)
            total_bet += float(r["games"] or 0) * stake
            series.append({"date": r["d"], "daily_net": float(r["net"] or 0.0), "cumulative": cum})
        roi = (cum / total_bet) if total_bet > 0 else None
        return {"range": {"start": start, "end": end}, "stake": stake, "payout": payout, "series": series, "final": cum, "roi": roi}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/schedule")
async def update_schedule(cfg: ScheduleConfig):
    global _scheduler
    if cfg.enable:
        if _scheduler is None:
            _scheduler = PipelineScheduler()
            _scheduler.schedule_pipeline()
        # Update interval/window dynamically if provided
        if cfg.interval_minutes:
            Config.SCHEDULER_CONFIG['run_window']['interval_minutes'] = int(cfg.interval_minutes)
        if cfg.start_hour is not None:
            Config.SCHEDULER_CONFIG['run_window']['start_hour'] = int(cfg.start_hour)
        if cfg.end_hour is not None:
            Config.SCHEDULER_CONFIG['run_window']['end_hour'] = int(cfg.end_hour)
        return {"scheduled": True, "config": Config.SCHEDULER_CONFIG}
    else:
        if _scheduler is not None and _scheduler.scheduler:
            _scheduler.scheduler.shutdown(wait=False)
            _scheduler = None
        return {"scheduled": False}

@app.get("/schedule/status")
async def schedule_status():
    return {
        "scheduled": _scheduler is not None,
        "config": Config.SCHEDULER_CONFIG,
    }


def table_has_column(engine, table_name: str, column_name: str) -> bool:
    try:
        sql = text(
            """
            SELECT 1
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = :t
              AND COLUMN_NAME = :c
            LIMIT 1
            """
        )
        with engine.connect() as conn:
            return conn.execute(sql, {"t": table_name, "c": column_name}).scalar() is not None
    except Exception:
        return False


def list_table_columns(engine, table_name: str) -> Set[str]:
    try:
        sql = text(
            """
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = :t
            """
        )
        with engine.connect() as conn:
            return {r[0] for r in conn.execute(sql, {"t": table_name}).all()}
    except Exception:
        return set()


def pick_tie_breaker(columns: Set[str]) -> Optional[str]:
    for c in ("UUID", "id", "GameKey", "CapturedAt"):
        if c in columns:
            return c
    return None


@app.get("/predictions/today")
async def predictions_today():
    try:
        db = DBConnector()
        repo = PredictionRepository(db)
        tz = ZoneInfo(Config.TIMEZONE)
        today = datetime.datetime.now(tz).strftime('%Y%m%d')
        df = repo.fetch_last_pregame_by_date(today)
        # Also include finals from predictions table for this date
        engine = db.get_engine()
        with engine.connect() as conn:
            if table_has_column(engine, "moneypuck_predictions", "Phase"):
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src AND (Phase = 'final' OR Phase IS NULL)"
                )
            else:
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src"
                )
            finals = conn.execute(finals_sql, {"src": today}).mappings().all()
        return {"date": today, "pregame": df.to_dict(orient='records'), "finals": [dict(r) for r in finals]}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/predictions/latest")
async def predictions_latest():
    try:
        db = DBConnector()
        repo = PredictionRepository(db)
        engine = db.get_engine()
        with engine.connect() as conn:
            latest = conn.execute(text("SELECT MAX(SourceDate) FROM moneypuck_predictions WHERE SourceDate IS NOT NULL")).scalar()
        if not latest:
            raise HTTPException(status_code=404, detail="no data")
        df = repo.fetch_last_pregame_by_date(latest)
        with engine.connect() as conn:
            if table_has_column(engine, "moneypuck_predictions", "Phase"):
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src AND (Phase = 'final' OR Phase IS NULL)"
                )
            else:
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src"
                )
            finals = conn.execute(finals_sql, {"src": latest}).mappings().all()
        return {"date": latest, "pregame": df.to_dict(orient='records'), "finals": [dict(r) for r in finals]}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/predictions/history")
async def predictions_history(date: str):
    try:
        datetime.datetime.strptime(date, "%Y%m%d")
    except Exception:
        raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
    try:
        db = DBConnector()
        repo = PredictionRepository(db)
        df = repo.fetch_last_pregame_by_date(date)
        engine = db.get_engine()
        with engine.connect() as conn:
            if table_has_column(engine, "moneypuck_predictions", "Phase"):
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src AND (Phase = 'final' OR Phase IS NULL)"
                )
            else:
                finals_sql = text(
                    "SELECT * FROM moneypuck_predictions WHERE SourceDate = :src"
                )
            finals = conn.execute(finals_sql, {"src": date}).mappings().all()
        return {"date": date, "pregame": df.to_dict(orient='records'), "finals": [dict(r) for r in finals]}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

ALLOWED_TABLES = {"moneypuck_predictions", "moneypuck_prediction_snapshots", "vw_moneypuck_last_pregame"}

@app.get("/preview")
async def preview(
    table: str = "moneypuck_predictions",
    limit: int = 100,
    order_by: Optional[str] = None,
    desc: bool = True,
    date: Optional[str] = None,
    team: Optional[str] = None,
    offset: int = 0,
):
    if not re.match(r"^[A-Za-z0-9_]+$", table):
        raise HTTPException(status_code=400, detail="invalid table")
    if table not in ALLOWED_TABLES:
        raise HTTPException(status_code=400, detail=f"table not allowed. allowed: {sorted(ALLOWED_TABLES)}")
    if date and not re.match(r"^\d{8}$", date):
        raise HTTPException(status_code=400, detail="date must be YYYYMMDD")
    limit = max(1, min(limit, 1000))
    offset = max(0, min(offset, 1000000))

    try:
        db = DBConnector()
        engine = db.get_engine()
        columns = list_table_columns(engine, table)
        if order_by:
            if not re.match(r"^[A-Za-z0-9_]+$", order_by):
                raise HTTPException(status_code=400, detail="invalid order_by")
            if order_by not in columns:
                raise HTTPException(status_code=400, detail=f"order_by column not found in {table}")
        else:
            # Smart default ordering
            for candidate in ("CapturedAt", "DateTime", "created_at", "SourceDate"):
                if candidate in columns:
                    order_by = candidate
                    break

        where = []
        params = {"lim": limit, "off": offset}
        if date and "SourceDate" in columns:
            where.append("SourceDate = :date")
            params["date"] = date
        if team and {"Team_1_Name", "Team_2_Name"}.issubset(columns):
            where.append("(Team_1_Name LIKE :team OR Team_2_Name LIKE :team)")
            params["team"] = f"%{team}%"

        sql = f"SELECT * FROM {table}"
        if where:
            sql += " WHERE " + " AND ".join(where)
        if order_by:
            tie = pick_tie_breaker(columns)
            # Push NULLs last for both directions and add a stable tiebreaker
            sql += f" ORDER BY ({order_by} IS NULL), {order_by} {'DESC' if desc else 'ASC'}"
            if tie and tie != order_by:
                sql += f", {tie} ASC"
        sql += " LIMIT :lim OFFSET :off"

        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
        return {
            "table": table,
            "limit": limit,
            "offset": offset,
            "order_by": order_by,
            "desc": desc,
            "filters": {"date": date, "team": team},
            "rows": [dict(r) for r in rows],
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) 