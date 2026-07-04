import json
import re

with open("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/instagram_reel.html", "r") as f:
    html = f.read()

# Find all script blocks with application/json
script_blocks = re.findall(r'<script type="application/json"[^>]*>(.*?)</script>', html, re.DOTALL)

for i, block in enumerate(script_blocks):
    if "clips_metadata" in block:
        print(f"\nBlock {i} matches!")
        try:
            data = json.loads(block)
            
            # Find clips_metadata recursively
            found_metadata = []
            def search_dict(d, path=""):
                if isinstance(d, dict):
                    for k, v in d.items():
                        if k == "clips_metadata":
                            found_metadata.append((path, v))
                        search_dict(v, f"{path}.{k}")
                elif isinstance(d, list):
                    for idx, val in enumerate(d):
                        search_dict(val, f"{path}[{idx}]")
            search_dict(data)
            for path, meta in found_metadata:
                print(f"Path: {path}")
                print(json.dumps(meta, indent=2))
        except Exception as e:
            print("Error parsing:", e)
