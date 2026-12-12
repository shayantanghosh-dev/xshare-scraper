from utils.supabase_client import supabase

if __name__ == "__main__":
    for table in ("hackathons", "internships", "scholarships", "jobs"):
        supabase.table(table).select("id").limit(1).execute()
        print(f"{table}: read successful")
