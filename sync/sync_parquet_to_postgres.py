"""Syncs live_opportunities.parquet into PostgreSQL/Supabase via v10 Delta-Sync."""
from layer4_quality_engine.sync_parquet_to_postgres import sync_to_postgres

if __name__ == "__main__":
    sync_to_postgres()
