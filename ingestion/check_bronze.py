from bronze_writer import TABLE, get_catalog

table = get_catalog().load_table(TABLE)
data = table.scan(selected_fields=("event_id", "wiki")).to_arrow()

print(f"Total rows: {data.num_rows}")
print(f"Unique events: {len(set(data['event_id'].to_pylist()))}")
print("Top 5 wikis:")
counts = data.group_by("wiki").aggregate([("event_id", "count")])
for row in counts.sort_by([("event_id_count", "descending")]).slice(0, 5).to_pylist():
    print(f"  {row['wiki']}: {row['event_id_count']}")
