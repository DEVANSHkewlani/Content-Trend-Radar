import asyncio
import os
import json
import uuid
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sentence_transformers import SentenceTransformer
from dotenv import load_dotenv

# Load env file from parent directory
dotenv_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
load_dotenv(dotenv_path)

DATABASE_URL = os.environ.get("DATABASE_URL")

async def seed_data():
    print("Connecting to DB...")
    engine = create_async_engine(DATABASE_URL, pool_size=1)
    
    # 1. Load SBERT model to generate embeddings for seeded content items
    print("Loading SentenceTransformer model...")
    model = SentenceTransformer("all-MiniLM-L6-v2")
    
    # Define our clean, specific creator trends
    creator_trends = [
        {
            "label": "Ghost Prank Sheets & Sunglasses",
            "category": "creative",
            "is_active": True,
            "items": [
                {"title": "Ghost Prank challenge in public!", "body": "POV: you wear a bedsheet and sunglasses in a library and just stare. #ghostprank #funny #comedy", "source": "tiktok", "author": "prank_master", "url": "https://www.tiktok.com/@prank_master/video/1"},
                {"title": "Bedsheet ghost prank gone wrong 😂", "body": "She got so scared when the ghost started walking. Bed sheet sunglasses challenge. #ghostprank #shorts", "source": "youtube_shorts", "author": "viral_comedy", "url": "https://www.youtube.com/shorts/2"},
                {"title": "Aesthetic ghost photo shoot trend", "body": "Trying the viral ghost prank with sunglasses on. Looks so cool! #ghostprank #reels", "source": "instagram", "author": "photo_guy", "url": "https://www.instagram.com/reel/DVOaskok8Ju/"},
                {"title": "Public ghost prank compilation", "body": "Staring at strangers wearing bedsheets in the mall. Best reactions! #ghostprank #viral", "source": "tiktok", "author": "funny_reacts", "url": "https://www.tiktok.com/@funny_reacts/video/3"},
                {"title": "How to do the ghost trend", "body": "Bedsheet, black sunglasses, and a wide-angle camera. Easy creator tutorial! #ghostprank #creator", "source": "instagram", "author": "tutorial_queen", "url": "https://www.instagram.com/reel/DVlQSpfk8tl/"}
            ],
            "score": 96.5,
            "status": "exploding",
            "velocity": 12.4,
            "momentum": 8.5,
            "sources": ["instagram", "tiktok", "youtube_shorts"],
            "opportunity": {
                "opportunity_type": "velocity_spike",
                "title": "Interest in 'Ghost Prank Sheets & Sunglasses' is growing 12.4x faster than usual",
                "description": "The classic 'Ghost Prank' has spiked in search interest by 12.4x over the last 3 hours. Creators wear a bedsheet and sunglasses in public spaces. Easy replication format.",
                "competition_level": "medium",
                "urgency_hours": 3,
                "target_region": "",
                "recommended_format": "POV overlay with high-contrast text and phonk transition audio",
                "target_hook": "I tried the ghost prank in public and this happened...",
                "action_blueprint": "1. Setup: Get a plain white bedsheet and black sunglasses.\n2. Shoot: Visit a crowded public area and stand completely still.\n3. Music: Use the trending 'Phonk Beat Alpha' sound.\n4. CTA: Ask viewers to comment what they would do if they saw you.",
                "niche": "Comedy & Entertainment"
            }
        },
        {
            "label": "Silent Review ASMR Skincare",
            "category": "lifestyle",
            "is_active": True,
            "items": [
                {"title": "Silent review of my morning skincare routine", "body": "ASMR tapping and facial expressions. Silent skincare review. #silentreview #skincare #asmr", "source": "tiktok", "author": "asmr_glow", "url": "https://www.tiktok.com/@asmr_glow/video/4"},
                {"title": "Tapping and silent skincare review 🤫", "body": "Reviews using only facial expressions and tapping sounds on the bottles. #silentreview #skincare", "source": "instagram", "author": "skincare_steph", "url": "https://www.instagram.com/reel/DXH0D7MjzSo/"},
                {"title": "Silent makeup & skincare review ASMR", "body": "The popular silent review trend. Tapping on bottles and showing results. #silentreview #asmr", "source": "youtube_shorts", "author": "makeup_by_mia", "url": "https://www.youtube.com/shorts/5"},
                {"title": "Why is everyone doing silent reviews?", "body": "Reviewing the top ordinary serums silently. Tapping sounds. #silentreview #reels", "source": "instagram", "author": "beauty_bytes", "url": "https://www.instagram.com/reel/DXBUlzXk0sr/"},
                {"title": "Silent skincare review ordinary serums", "body": "ASMR review of hydrating serums with facial expressions. #silentreview #skincare #asmr", "source": "tiktok", "author": "serum_silent", "url": "https://www.tiktok.com/@serum_silent/video/5"}
            ],
            "score": 88.0,
            "status": "growing",
            "velocity": 5.2,
            "momentum": 4.1,
            "sources": ["instagram", "tiktok", "youtube_shorts"],
            "opportunity": {
                "opportunity_type": "regional_gap",
                "title": "'Silent Review ASMR Skincare' is trending in US but hasn't reached IN yet",
                "description": "The 'Silent Review' format is massive in the US (3M+ views/day) where creators review products using only expressions and tapping sounds. Near-zero saturation in India. Tap into this gap today.",
                "competition_level": "low",
                "urgency_hours": 12,
                "target_region": "IN",
                "recommended_format": "Aesthetic ASMR desk setup with tapping sounds",
                "target_hook": "Silent review of everything I bought this month...",
                "action_blueprint": "1. Hook: Hold a product close to the camera and tap it with your nails.\n2. Expressions: Shake your head 'yes' or 'no' with exaggerated facial expressions.\n3. Captions: Add clean minimal text overlay showing the rating.\n4. CTA: Tell audience to follow for more silent reviews.",
                "niche": "Lifestyle & ASMR"
            }
        },
        {
            "label": "Phonk Transition Dance",
            "category": "dance",
            "is_active": True,
            "items": [
                {"title": "New phonk transition dance challenge", "body": "Dancing to the viral phonk beat transition. #phonkdance #transition #dance", "source": "tiktok", "author": "dance_crew", "url": "https://www.tiktok.com/@dance_crew/video/6"},
                {"title": "Fast cut transition dance compilation", "body": "The best transitions matching the beat drop. #phonkdance #shorts", "source": "youtube_shorts", "author": "shorts_trend", "url": "https://www.youtube.com/shorts/7"},
                {"title": "Phonk transition dance tutorial", "body": "Step-by-step tutorial of the trending phonk transition. #phonkdance #tutorial", "source": "youtube_shorts", "author": "dance_coach", "url": "https://www.youtube.com/shorts/8"},
                {"title": "Viral phonk dance on reels", "body": "High energy phonk transition dance. #phonkdance #reels", "source": "instagram", "author": "reel_dance", "url": "https://www.instagram.com/reel/DWXp6t9iF9f/"},
                {"title": "Neon lights phonk transition", "body": "Visual transition matching the beat drop. #phonkdance #transition", "source": "instagram", "author": "edit_god", "url": "https://www.instagram.com/reel/DWXwmnZCTpP/"}
            ],
            "score": 92.4,
            "status": "exploding",
            "velocity": 9.1,
            "momentum": 6.8,
            "sources": ["instagram", "tiktok", "youtube_shorts"],
            "opportunity": {
                "opportunity_type": "cross_platform_early",
                "title": "'Phonk Transition Dance' is trending on YouTube but not yet on Instagram or TikTok",
                "description": "A specific high-energy dance to 'Phonk Beat Alpha' is accumulating millions of views on YouTube Shorts but has zero traction on Reels yet. Launch it on Reels to override recommendation algorithm.",
                "competition_level": "low",
                "urgency_hours": 24,
                "target_region": "",
                "recommended_format": "Fast-cut transition dance with neon lighting",
                "target_hook": "The dance trend that YouTube is obsessed with right now...",
                "action_blueprint": "1. Audio: Load the trending 'Phonk Beat Alpha' audio track.\n2. Move: Perform a simple 2-step dance leading up to the drop.\n3. Transition: Cut on the exact bass drop to a different outfit or location.\n4. Posting: Tag the sound ID and use transition hashtags.",
                "niche": "Dance & Transitions"
            }
        },
        {
            "label": "ASMR Morning Coffee Routine",
            "category": "lifestyle",
            "is_active": True,
            "items": [
                {"title": "ASMR Morning coffee preparation", "body": "Pouring espresso, milk froth, ice cube clinking sounds. Relaxing morning vlog. #asmr #coffee #morningroutine", "source": "instagram", "author": "aesthetic_living", "url": "https://www.instagram.com/reel/DXMbv0ejYe9/"},
                {"title": "Morning coffee routine aesthetic", "body": "Brewing iced vanilla latte ASMR tapping. #morningroutine #coffee #asmr", "source": "tiktok", "author": "coffee_babe", "url": "https://www.tiktok.com/@coffee_babe/video/9"},
                {"title": "Silent morning coffee vlog ASMR", "body": "No talking, just high-quality sound of coffee pouring and spoon stirring. #coffee #asmr #vlog", "source": "youtube_shorts", "author": "morning_vlog", "url": "https://www.youtube.com/shorts/10"}
            ],
            "score": 75.0,
            "status": "growing",
            "velocity": 4.1,
            "momentum": 3.0,
            "sources": ["instagram", "tiktok", "youtube_shorts"],
            "opportunity": {
                "opportunity_type": "regional_gap",
                "title": "'ASMR Morning Coffee Routine' is trending in US but hasn't reached IN yet",
                "description": "High-quality visual ASMR coffee vlogs are growing rapidly in the US. Near-zero saturation in India, where iced coffee prep hacks are highly searched. Capitalize early.",
                "competition_level": "low",
                "urgency_hours": 12,
                "target_region": "IN",
                "recommended_format": "Top-down aesthetic pouring montage",
                "target_hook": "How to make the perfect aesthetic iced coffee at home...",
                "action_blueprint": "1. Camera: Position a tripod top-down over your cup.\n2. ASMR: Ensure absolute silence, capture ice clinking and milk frothing.\n3. Coloring: Apply a warm cozy filter to the video.\n4. CTA: Ask viewers what their go-to morning drink is.",
                "niche": "Lifestyle & Vlogging"
            }
        }
    ]

    audio_trends = [
        {
            "audio_name": "Million Dollar Baby",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 1850000,
            "use_count_prev": 1200000,
            "growth_rate": 54.1,
            "trend_score": 98.5,
            "artist": "Tommy Richman",
            "sample_urls": ["https://www.instagram.com/reel/DXMbv0ejYe9/"]
        },
        {
            "audio_name": "Nasty",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 1420000,
            "use_count_prev": 950000,
            "growth_rate": 49.5,
            "trend_score": 95.0,
            "artist": "Tinashe",
            "sample_urls": ["https://www.instagram.com/reel/DXBUlzXk0sr/"]
        },
        {
            "audio_name": "Not Like Us",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 2100000,
            "use_count_prev": 1500000,
            "growth_rate": 40.0,
            "trend_score": 99.0,
            "artist": "Kendrick Lamar",
            "sample_urls": ["https://www.instagram.com/reel/DXEHMyqgry9/", "https://www.instagram.com/reel/DXWZgwLiTBX/?utm_source=popular_topic_grid"]
        },
        {
            "audio_name": "Espresso",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 1950000,
            "use_count_prev": 1400000,
            "growth_rate": 39.2,
            "trend_score": 97.8,
            "artist": "Sabrina Carpenter",
            "sample_urls": ["https://www.instagram.com/reel/DXH0D7MjzSo/"]
        },
        {
            "audio_name": "Lofi Study Beats",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 850000,
            "use_count_prev": 700000,
            "growth_rate": 21.4,
            "trend_score": 85.0,
            "artist": "Chill Hop",
            "sample_urls": ["https://www.instagram.com/reel/DWXwmnZCTpP/"]
        },
        {
            "audio_name": "Phonk Beat Alpha",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 1200000,
            "use_count_prev": 980000,
            "growth_rate": 22.4,
            "trend_score": 90.0,
            "artist": "Rave Culture",
            "sample_urls": ["https://www.instagram.com/reel/DWXp6t9iF9f/"]
        },
        {
            "audio_name": "Sunset Vibes",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 450000,
            "use_count_prev": 410000,
            "growth_rate": 9.7,
            "trend_score": 70.0,
            "artist": "Lush Scapes",
            "sample_urls": ["https://www.instagram.com/reel/DVlQSpfk8tl/"]
        },
        {
            "audio_name": "Ethereal Echoes",
            "platform": "instagram",
            "region": "GLOBAL",
            "use_count": 890000,
            "use_count_prev": 800000,
            "growth_rate": 11.2,
            "trend_score": 75.0,
            "artist": "Atmosphere Labs",
            "sample_urls": ["https://www.instagram.com/reel/DVOaskok8Ju/"]
        }
    ]

    async with engine.begin() as conn:
        print("Clearing database tables for clean specific creator seed...")
        await conn.execute(text("TRUNCATE TABLE content_items CASCADE"))
        await conn.execute(text("TRUNCATE TABLE trend_scores CASCADE"))
        await conn.execute(text("TRUNCATE TABLE opportunities CASCADE"))
        await conn.execute(text("TRUNCATE TABLE audio_trends CASCADE"))
        await conn.execute(text("TRUNCATE TABLE trend_clusters CASCADE"))
        print("Database cleared!")

    async with AsyncSession(engine) as session:
        now_ts = datetime.now(timezone.utc)
        
        # 2. Seed trend clusters & content items
        for t in creator_trends:
            # Create the trend cluster
            res = await session.execute(text("""
                INSERT INTO trend_clusters (label, category, item_count, source_list, is_active, last_seen_at)
                VALUES (:label, :cat, :cnt, :srcs, TRUE, NOW())
                RETURNING id
            """), {
                "label": t["label"], "cat": t["category"], "cnt": len(t["items"]),
                "srcs": t["sources"]
            })
            cid = res.scalar()
            
            # Create content items and generate their vector embeddings
            for item in t["items"]:
                text_to_embed = f"{item['title']}. {item['title']}. {item['body']}"
                vec = model.encode(text_to_embed, normalize_embeddings=True)
                vec_str = "[" + ",".join(f"{v:.6f}" for v in vec.tolist()) + "]"
                
                # Split keywords from hashtags/title
                kws = [w.strip(".,!?\"'") for w in item["title"].lower().split() if len(w) > 3]
                
                await session.execute(text("""
                    INSERT INTO content_items (
                        source, source_id, content_type, url, title, body_text, author,
                        language, region, engagement_raw, engagement_normalized,
                        keywords, category, embedding, needs_embedding, created_at, cluster_id
                    )
                    VALUES (
                        :source, :sid, 'video', :url, :title, :body, :author,
                        'en', 'US', '{"likes": 1200}', 1200.0,
                        :kws, :cat, CAST(:vec AS vector), FALSE, NOW(), :cid
                    )
                """), {
                    "source": item["source"],
                    "sid": f"seed_{uuid.uuid4().hex[:10]}",
                    "url": item.get("url", f"https://www.{item['source']}.com/reel/sample"),
                    "title": item["title"],
                    "body": item["body"],
                    "author": item["author"],
                    "kws": kws,
                    "cat": t["category"],
                    "vec": vec_str,
                    "cid": cid
                })
            
            # Create corresponding trend score
            await session.execute(text("""
                INSERT INTO trend_scores (
                    cluster_id, scored_at, item_count, engagement, velocity,
                    momentum, source_diversity, trend_score, status, label, sources
                )
                VALUES (
                    :cid, :now_ts, :cnt, 6000, :vel, :mom, 0.8, :score, :status, :label, :sources
                )
            """), {
                "cid": cid, "now_ts": now_ts, "cnt": len(t["items"]),
                "vel": t["velocity"], "mom": t["momentum"], "score": t["score"],
                "status": t["status"], "label": t["label"], "sources": t["sources"]
            })
            
            # Create corresponding opportunity
            opp = t["opportunity"]
            await session.execute(text("""
                INSERT INTO opportunities (
                    cluster_id, opportunity_type, title, description,
                    competition_level, urgency_hours, target_region, score,
                    recommended_format, target_hook, action_blueprint, niche, created_at
                )
                VALUES (
                    :cid, :ot, :title, :desc, :comp, :urgency, :region, :score,
                    :rec, :hook, :blueprint, :niche, NOW()
                )
            """), {
                "cid": cid, "ot": opp["opportunity_type"], "title": opp["title"],
                "desc": opp["description"], "comp": opp["competition_level"],
                "urgency": opp["urgency_hours"], "region": opp["target_region"],
                "score": t["score"], "rec": opp["recommended_format"],
                "hook": opp["target_hook"], "blueprint": opp["action_blueprint"],
                "niche": opp["niche"]
            })
            
        # 3. Seed audio trends
        for a in audio_trends:
            await session.execute(text("""
                INSERT INTO audio_trends (
                    audio_name, platform, region, use_count, use_count_prev,
                    growth_rate, trend_score, artist, sample_urls, last_seen_at
                )
                VALUES (
                    :audio, :platform, :region, :cnt, :cnt_prev, :growth, :score, :artist, :urls, NOW()
                )
            """), {
                "audio": a["audio_name"], "platform": a["platform"], "region": a["region"],
                "cnt": a["use_count"], "cnt_prev": a["use_count_prev"], "growth": a["growth_rate"],
                "score": a["trend_score"], "artist": a["artist"], "urls": a["sample_urls"]
            })
            
        await session.commit()
        print("Successfully seeded all custom creator trends and audio assets!")

if __name__ == "__main__":
    asyncio.run(seed_data())
