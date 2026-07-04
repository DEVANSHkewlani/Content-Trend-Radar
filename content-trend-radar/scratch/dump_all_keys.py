import json
import re

with open("/Users/devanshkewlani/Downloads/trend/content-trend-radar/scratch/instagram_reel.html", "r") as f:
    html = f.read()

script_blocks = re.findall(r'<script type="application/json"[^>]*>(.*?)</script>', html, re.DOTALL)

for i, block in enumerate(script_blocks):
    if "clips_metadata" in block:
        print(f"\nBlock {i} matches!")
        try:
            data = json.loads(block)
            
            # Print all paths to keys containing sound/music/audio/artist
            found = []
            def search(d, path=""):
                if isinstance(d, dict):
                    for k, v in d.items():
                        if any(x in k.lower() for x in ["sound", "music", "audio", "artist", "track"]):
                            found.append((f"{path}.{k}", type(v).__name__, str(v)[:150]))
                        search(v, f"{path}.{k}")
                elif isinstance(d, list):
                    for idx, val in enumerate(d):
                        search(val, f"{path}[{idx}]")
            search(data)
            for p, t, v in found:
                print(f"Path: {p} ({t}) -> {v}")
        except Exception as e:
            print("Error parsing:", e)
