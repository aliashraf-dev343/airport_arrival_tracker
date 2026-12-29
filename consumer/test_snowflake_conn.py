"""Quick check that config/snowflake.env works. Run: python consumer/test_snowflake_conn.py"""
from snowflake_consumer import connect

if __name__ == "__main__":
    conn = connect()
    cur = conn.cursor()
    cur.execute("SELECT CURRENT_VERSION(), CURRENT_ROLE(), CURRENT_WAREHOUSE()")
    print(cur.fetchone())
    conn.close()
    print("OK - Snowflake connection works")
