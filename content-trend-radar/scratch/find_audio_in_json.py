import json
import re

with open("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/instagram_reel.html", "r") as f:
    html = f.read()

# Find all script blocks with application/json
script_blocks = re.findall(r'<script type="application/json"[^>]*>(.*?)</script>', html, re.DOTALL)
print(f"Found {len(script_blocks)} script blocks.")

for i, block in enumerate(script_blocks):
    if "music" in block.lower() or "audio" in block.lower():
        print(f"\nBlock {i} matches!")
        try:
            data = json.loads(block)
            # Recursively search for 'music' or 'audio' keys in dictionary
            found_keys = []
            def search_dict(d, path=""):
                if isinstance(d, dict):
                    for k, v in d.items():
                        if "music" in k.lower() or "audio" in k.lower():
                            found_keys.append((f"{path}.{k}", str(v)[:200]))
                        search_dict(v, f"{path}.{k}")
                elif isinstance(d, list):
                    for idx, val in enumerate(d):
                        search_dict(val, f"{path}[{idx}]")
            search_dict(data)
            print("Found matching keys:", len(found_keys))
            for k, v in found_keys[:10]:
                print(f"  Key: {k} -> {v}")
        except Exception as e:
            print("JSON parse failed for block", i, e)
