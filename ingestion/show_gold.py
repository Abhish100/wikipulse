import duckdb

con = duckdb.connect("wikipulse.duckdb", read_only=True)

print("Top 10 wikis")
con.sql("SELECT * FROM gold_wiki_activity ORDER BY total_events DESC, wiki LIMIT 10").show()

print("Latest 10 minutes that have data (UTC)")
con.sql("SELECT * FROM gold_events_per_minute ORDER BY event_minute DESC LIMIT 10").show()

con.close()
