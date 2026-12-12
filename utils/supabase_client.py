import os
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()
url = os.getenv("SUPABASE_URL")
key = os.getenv("SUPABASE_KEY")
if not url or not key:
    raise RuntimeError("Configure SUPABASE_URL and SUPABASE_KEY in the backend environment")
supabase = create_client(url, key)
