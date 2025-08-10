#!/usr/bin/env python3
import os
import argparse
from sqlalchemy import create_engine, text

def get_engine():
    host = os.getenv("DB_HOST", "localhost")
    port = int(os.getenv("DB_PORT", "3306"))
    user = os.getenv("DB_USER", "root")
    pwd  = os.getenv("DB_PASSWORD", "")
    db   = os.getenv("DB_DATABASE", "NHL")
    url = f"mysql+pymysql://{user}:{pwd}@{host}:{port}/{db}"
    return create_engine(url, pool_pre_ping=True)

def main():
    ap = argparse.ArgumentParser(description="Clean moneypuck_predictions: remove live rows and mismatched finals.")
    ap.add_argument("--date", help="Limit to a specific YYYYMMDD SourceDate", default=None)
    ap.add_argument("--dry-run", action="store_true", help="Show counts only, do not delete")
    args = ap.parse_args()

    where_date = " AND p.SourceDate = :d" if args.date else ""
    params = {"d": args.date} if args.date else {}

    # 1) Live rows
    count_live_sql = text(f"""
        SELECT COUNT(*) FROM moneypuck_predictions p
        WHERE COALESCE(p.Phase,'') = 'live'{where_date}
    """)
    delete_live_sql = text(f"""
        DELETE FROM moneypuck_predictions
        WHERE COALESCE(Phase,'') = 'live'{(" AND SourceDate = :d" if args.date else "")}
    """)

    # 2) Finals that don't match a final on the same SourceDate in moneypuck_final_games
    #    Compare teams case-insensitively and order-insensitively.
    count_mismatch_sql = text(f"""
        SELECT COUNT(*)
        FROM moneypuck_predictions p
        WHERE (p.Phase = 'final' OR LOWER(COALESCE(p.Status,'')) LIKE '%final%')
          {where_date}
          AND NOT EXISTS (
            SELECT 1
            FROM moneypuck_final_games f
            WHERE f.SourceDate = p.SourceDate
              AND (
                (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_1_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_2_Name)))
                OR
                (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_2_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_1_Name)))
              )
          )
    """)

    delete_mismatch_sql = text(f"""
        DELETE p FROM moneypuck_predictions p
        WHERE (p.Phase = 'final' OR LOWER(COALESCE(p.Status,'')) LIKE '%final%')
          {where_date}
          AND NOT EXISTS (
            SELECT 1
            FROM moneypuck_final_games f
            WHERE f.SourceDate = p.SourceDate
              AND (
                (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_1_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_2_Name)))
                OR
                (UPPER(TRIM(f.Team_1_Name)) = UPPER(TRIM(p.Team_2_Name)) AND UPPER(TRIM(f.Team_2_Name)) = UPPER(TRIM(p.Team_1_Name)))
              )
          )
    """)

    engine = get_engine()
    with engine.begin() as conn:
        live_ct = conn.execute(count_live_sql, params).scalar()
        mis_ct  = conn.execute(count_mismatch_sql, params).scalar()

        print({"dry_run": args.dry_run, "date": args.date, "live_rows": int(live_ct), "mismatched_finals": int(mis_ct)})

        if not args.dry_run:
            if live_ct:
                conn.execute(delete_live_sql, params)
            if mis_ct:
                conn.execute(delete_mismatch_sql, params)
            print({"deleted_live": int(live_ct), "deleted_mismatched_finals": int(mis_ct)})

if __name__ == "__main__":
    main()