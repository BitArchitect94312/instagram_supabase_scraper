"""
instagram_supabase_scraper.py

This script illustrates how to scrape recent Instagram posts from a list of
usernames using the RapidAPI "real‑time Instagram scraper" and write them
efficiently into a Supabase/PostgreSQL database.  It respects a strict
rate‑limit of two requests per second (RapidAPI's Pro plan) and batches
database writes for efficiency.

To run this script you will need to set a few environment variables:

RAPIDAPI_KEY
    Your RapidAPI key with access to the real‑time Instagram scraper API.

DATABASE_URL
    A Postgres connection URL in the format accepted by asyncpg.  For
    Supabase you can find this in the "Connection string" section of the
    project's settings.  Example: 
        postgres://postgres:yourpassword@db.your-project.supabase.co:5432/postgres

CONCURRENCY  (optional)
    Number of accounts to scrape in parallel.  Defaults to 2.  With the
    global rate limiter in place this won't exceed the 2 requests per
    second allowed by the RapidAPI plan.

USERNAMES
    A comma‑separated list of Instagram usernames to scrape.  You could
    alternatively modify `main()` to load this list from the database or
    another source.

The script creates (if they don't already exist) two tables:

    accounts(
        id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        unique_id text UNIQUE NOT NULL,
        user_id text,
        username text,
        follower_count int,
        following_count int,
        created_at timestamptz DEFAULT now(),
        updated_at timestamptz DEFAULT now()
    );

    posts(
        video_id text PRIMARY KEY,
        account_id uuid REFERENCES accounts(id) ON DELETE CASCADE,
        caption text,
        view_count int,
        like_count int,
        comment_count int,
        share_count int,
        code text,
        timestamp timestamptz,
        created_at timestamptz DEFAULT now(),
        updated_at timestamptz DEFAULT now()
    );

Each post is keyed by its `video_id`.  The script upserts posts so that
future runs will update views/likes/comments without creating duplicates.

Warning: This scraper is provided for educational purposes.  You should
review and comply with Instagram's terms of service and any applicable
laws before scraping content.
"""

import os
import asyncio
import logging
from typing import List, Dict, Optional

import httpx
from aiolimiter import AsyncLimiter
import asyncpg


RAPIDAPI_HOST = "real-time-instagram-scraper-api1.p.rapidapi.com"


class InstagramScraper:
    """Scrape recent posts and user info from Instagram via RapidAPI."""

    def __init__(self, api_key: str, db_url: str, concurrency: int = 2):
        self.api_key = api_key
        self.db_url = db_url
        # Limit to 2 requests/second as per RapidAPI Pro plan【626923260782392†screenshot】
        self.rate_limiter = AsyncLimiter(2, 1)
        # Optional per‑minute limiter can be added here if needed
        self.concurrency = concurrency

    async def fetch_user_info(self, client: httpx.AsyncClient, username: str) -> Dict:
        """Fetch user information (followers, followings, id, etc.)."""
        url = f"https://{RAPIDAPI_HOST}/v1/user_info"
        params = {"username_or_id": username}
        headers = {
            "X-RapidAPI-Key": self.api_key,
            "X-RapidAPI-Host": RAPIDAPI_HOST,
        }
        async with self.rate_limiter:
            resp = await client.get(url, params=params, headers=headers, timeout=30)
        resp.raise_for_status()
        return resp.json()

    async def fetch_user_posts(self, client: httpx.AsyncClient, username: str) -> List[Dict]:
        """Fetch a single page of posts for a user.

        This helper returns a tuple `(items, next_max_id)` where `items` is
        the list of posts returned on this page and `next_max_id` is the
        value that should be passed to the next request to continue
        pagination.  If `next_max_id` is ``None``, there are no more pages.

        The RapidAPI endpoint allows at most 12 posts per call【626923260782392†screenshot】.
        The optional ``max_id`` parameter is taken from the previous
        response's ``paging_info.max_id`` to fetch the next set of posts.
        """
        url = f"https://{RAPIDAPI_HOST}/v1/user_posts"
        params = {"username_or_id": username}
        headers = {
            "X-RapidAPI-Key": self.api_key,
            "X-RapidAPI-Host": RAPIDAPI_HOST,
        }
        # Allow caller to pass a max_id for pagination
        # Pop it from kwargs if present
        max_id = None
        # Use a nonlocal to attach to function scope (passed via **kwargs)
        # but here we simply expect caller to pass it in params if needed
        # so check if params contains 'max_id'
        # We deliberately do not set 'count' because the API's default (12)
        # returns the maximum allowed posts per page【626923260782392†screenshot】.
        if "max_id" in params:
            max_id = params["max_id"]
        if max_id:
            params["max_id"] = max_id
        async with self.rate_limiter:
            resp = await client.get(url, params=params, headers=headers, timeout=30)
        resp.raise_for_status()
        data = resp.json() or {}
        items = data.get("items", [])
        # Determine next max_id for pagination
        paging = data.get("paging_info") or {}
        next_max_id = None
        if paging.get("more_available"):
            # Some API variants use 'max_id' for the next page
            next_max_id = paging.get("max_id") or paging.get("maxCursor") or None
        return items, next_max_id

    async def fetch_all_posts(self, client: httpx.AsyncClient, username: str) -> List[Dict]:
        """Fetch **all** available posts for a user by following pagination.

        This helper repeatedly calls ``fetch_user_posts`` using the
        ``max_id`` returned in the previous response until no further pages
        are available.  It yields all posts it encounters.  Note that
        Instagram accounts with many posts can produce hundreds of API
        requests.  Because RapidAPI limits calls to 2 per second, scraping
        very large accounts may take a long time.  Consider storing a
        ``last_seen`` timestamp in your database and stopping when you
        encounter posts older than that to avoid re‑scraping your entire
        history on every run.
        """
        all_items: List[Dict] = []
        next_max_id: Optional[str] = None
        # First request has no max_id
        while True:
            # Build params per iteration
            params = {"username_or_id": username}
            if next_max_id:
                params["max_id"] = next_max_id
            url = f"https://{RAPIDAPI_HOST}/v1/user_posts"
            headers = {
                "X-RapidAPI-Key": self.api_key,
                "X-RapidAPI-Host": RAPIDAPI_HOST,
            }
            async with self.rate_limiter:
                resp = await client.get(url, params=params, headers=headers, timeout=30)
            resp.raise_for_status()
            data = resp.json() or {}
            items = data.get("items", [])
            all_items.extend(items)
            paging = data.get("paging_info") or {}
            if paging.get("more_available"):
                next_max_id = paging.get("max_id") or paging.get("maxCursor") or None
                if not next_max_id:
                    break  # no next page pointer; stop
            else:
                break
        return all_items

    @staticmethod
    def parse_post(item: Dict) -> Optional[Dict[str, Optional[str]]]:
        """Extract only the fields we care about from a post JSON.

        Returns None if required fields are missing.  Required: media.id.
        """
        media = item.get("media") or {}
        video_id = str(media.get("id"))
        if not video_id:
            return None
        # caption may be missing; default to empty string
        caption_obj = media.get("caption") or {}
        caption_text = caption_obj.get("text") or ""
        # convert seconds since epoch to ISO timestamptz (UTC)
        taken_at = media.get("taken_at")
        timestamp = None
        if taken_at:
            try:
                # Multiply by 1000 to convert to milliseconds for Python's fromtimestamp
                timestamp = taken_at
            except Exception:
                timestamp = None
        return {
            "video_id": video_id,
            "code": media.get("code") or "",
            "caption": caption_text,
            "view_count": media.get("play_count"),
            "like_count": media.get("like_count"),
            "comment_count": media.get("comment_count"),
            "share_count": media.get("share_count"),
            "timestamp": timestamp,
        }

    async def upsert_account(self, conn: asyncpg.Connection, username: str, user_data: Dict) -> str:
        """Insert or update an account record and return its database id."""
        user_id = str(user_data.get("id"))
        follower_count = user_data.get("follower_count") or 0
        following_count = user_data.get("following_count") or 0
        result = await conn.fetchrow(
            """
            INSERT INTO accounts (unique_id, user_id, username, follower_count, following_count)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (unique_id) DO UPDATE
                SET user_id = EXCLUDED.user_id,
                    username = EXCLUDED.username,
                    follower_count = EXCLUDED.follower_count,
                    following_count = EXCLUDED.following_count,
                    updated_at = now()
            RETURNING id
            """,
            username,
            user_id,
            user_data.get("username") or username,
            follower_count,
            following_count,
        )
        return str(result["id"])

    async def upsert_posts(self, conn: asyncpg.Connection, account_id: str, posts: List[Dict]):
        """Batch upsert posts for one account.

        Splits posts into chunks of 10 (Airtable's limit) but Postgres can handle
        larger chunks; adjust chunk size as needed.  Upsert updates counts and
        captions for existing posts.
        """
        if not posts:
            return
        # Convert timestamp seconds to timestamptz
        records = []
        for p in posts:
            ts = None
            if p.get("timestamp") is not None:
                ts = p["timestamp"]
            records.append((
                p["video_id"],
                account_id,
                p.get("caption"),
                p.get("view_count"),
                p.get("like_count"),
                p.get("comment_count"),
                p.get("share_count"),
                p.get("code"),
                ts,
            ))
        # Upsert posts in one executemany call
        await conn.executemany(
            """
            INSERT INTO posts (
                video_id, account_id, caption, view_count, like_count,
                comment_count, share_count, code, timestamp
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8, to_timestamp($9))
            ON CONFLICT (video_id) DO UPDATE
                SET caption = EXCLUDED.caption,
                    view_count = EXCLUDED.view_count,
                    like_count = EXCLUDED.like_count,
                    comment_count = EXCLUDED.comment_count,
                    share_count = EXCLUDED.share_count,
                    code = EXCLUDED.code,
                    timestamp = EXCLUDED.timestamp,
                    updated_at = now()
            """,
            records
        )

    async def scrape_user(self, pool: asyncpg.Pool, username: str) -> None:
        """Scrape **all posts** for one user and write data into the database.

        This method respects the API's rate limits and paginates through
        all available posts.  Posts are pruned as they are read and
        upserted in batches to minimise memory usage.  If an account has
        thousands of posts this can take considerable time due to the 2
        requests/second limit.  You can implement your own stopping
        condition (e.g. based on a timestamp) by checking the parsed
        posts and breaking early.
        """
        async with httpx.AsyncClient() as client, pool.acquire() as conn:
            try:
                # Fetch user info and upsert account
                user_info = await self.fetch_user_info(client, username)
                user_data = user_info.get("data") or {}
                account_db_id = await self.upsert_account(conn, username, user_data)
                # Now fetch all pages of posts
                next_max_id: Optional[str] = None
                total_count = 0
                while True:
                    # Build params for this page
                    params = {"username_or_id": username}
                    if next_max_id:
                        params["max_id"] = next_max_id
                    url = f"https://{RAPIDAPI_HOST}/v1/user_posts"
                    headers = {
                        "X-RapidAPI-Key": self.api_key,
                        "X-RapidAPI-Host": RAPIDAPI_HOST,
                    }
                    async with self.rate_limiter:
                        resp = await client.get(url, params=params, headers=headers, timeout=30)
                    resp.raise_for_status()
                    data = resp.json() or {}
                    items = data.get("items", [])
                    # Prune and upsert this batch immediately to avoid storing many posts in memory
                    pruned_batch = []
                    for item in items:
                        p = self.parse_post(item)
                        if p:
                            pruned_batch.append(p)
                    if pruned_batch:
                        await self.upsert_posts(conn, account_db_id, pruned_batch)
                        total_count += len(pruned_batch)
                    # Determine next page
                    paging = data.get("paging_info") or {}
                    if paging.get("more_available"):
                        next_max_id = paging.get("max_id") or paging.get("maxCursor") or None
                        if not next_max_id:
                            break
                    else:
                        break
                logging.info(f"Processed {username}: {total_count} posts")
            except Exception as e:
                logging.error(f"Error processing {username}: {e}")

    async def init_db(self) -> asyncpg.Pool:
        """Create DB connection pool and ensure tables exist."""
        pool = await asyncpg.create_pool(dsn=self.db_url, min_size=1, max_size=max(self.concurrency, 2))
        async with pool.acquire() as conn:
            # Create tables if they don't exist
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
                    unique_id text UNIQUE NOT NULL,
                    user_id text,
                    username text,
                    follower_count int,
                    following_count int,
                    created_at timestamptz DEFAULT now(),
                    updated_at timestamptz DEFAULT now()
                );
                """
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS posts (
                    video_id text PRIMARY KEY,
                    account_id uuid REFERENCES accounts(id) ON DELETE CASCADE,
                    caption text,
                    view_count int,
                    like_count int,
                    comment_count int,
                    share_count int,
                    code text,
                    timestamp timestamptz,
                    created_at timestamptz DEFAULT now(),
                    updated_at timestamptz DEFAULT now()
                );
                """
            )
        return pool

    async def run(self, usernames: List[str]):
        """Scrape all usernames with limited concurrency."""
        pool = await self.init_db()
        sem = asyncio.Semaphore(self.concurrency)
        async def worker(user):
            async with sem:
                await self.scrape_user(pool, user)
        await asyncio.gather(*(worker(u) for u in usernames))
        await pool.close()


async def main():
    logging.basicConfig(level=logging.INFO)
    api_key = os.getenv("RAPIDAPI_KEY")
    db_url = os.getenv("DATABASE_URL")
    if not api_key or not db_url:
        raise RuntimeError("RAPIDAPI_KEY and DATABASE_URL must be set in the environment")
    usernames = [u.strip() for u in os.getenv("USERNAMES", "").split(",") if u.strip()]
    if not usernames:
        raise RuntimeError("Please provide USERNAMES as a comma‑separated list in the environment")
    concurrency = int(os.getenv("CONCURRENCY", "2"))
    scraper = InstagramScraper(api_key=api_key, db_url=db_url, concurrency=concurrency)
    await scraper.run(usernames)


if __name__ == "__main__":
    asyncio.run(main())
