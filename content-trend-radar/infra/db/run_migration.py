import asyncio
import os
import re
import asyncpg
from dotenv import load_dotenv

# Load env file
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), '.env')
load_dotenv(dotenv_path)

async def run():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not found in environment!")
        return

    # Convert postgresql+asyncpg:// to postgresql://
    clean_url = db_url.replace("postgresql+asyncpg://", "postgresql://")
    
    # Read SQL file
    sql_file = os.path.join(os.path.dirname(__file__), 'migration_v2.sql')
    with open(sql_file, 'r') as f:
        sql = f.read()

    print(f"Connecting to database...")
    conn = await asyncpg.connect(clean_url)
    try:
        print("Executing migration_v2.sql...")
        # Execute the SQL script (split by semicolons is not needed as execute runs multiple statements)
        await conn.execute(sql)
        print("Migration complete!")
    except Exception as e:
        print(f"Error executing migration: {e}")
    finally:
        await conn.close()

if __name__ == "__main__":
    asyncio.run(run())
