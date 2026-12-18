from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from redis.asyncio.cluster import RedisCluster as AsyncRedisCluster
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import ConnectionError, RedisClusterException
from prometheus_fastapi_instrumentator import Instrumentator
import os
import zlib

REDIS_HOST = os.getenv("REDIS_HOST", "redis-master")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
NUM_SHARDS = 120


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = AsyncRedisCluster(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        require_full_coverage=False,
        # 32 connections per Redis node per pod -> max 320 per leader across 10 pods
        max_connections=32,
        # Shorter than k6's 5s timeout so FastAPI fails fast instead of piling up
        socket_timeout=2.5,
        socket_connect_timeout=2.5,
        # Retry transient cluster/slot errors during re-sharding, NOT slow timeouts
        retry=Retry(ExponentialBackoff(), retries=2),
        retry_on_error=[ConnectionError, RedisClusterException, OSError],
    )
    await app.state.redis.initialize()
    yield
    await app.state.redis.aclose()


app = FastAPI(title="Global Leaderboard API", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


class ScoreUpdate(BaseModel):
    score: float


def get_shard_key(player_id: str) -> str:
    shard_index = zlib.crc32(player_id.encode("utf-8")) % NUM_SHARDS
    return f"leaderboard:shard:{shard_index}"


@app.post("/player/{player_id}/score")
async def update_score(player_id: str, data: ScoreUpdate):
    shard_key = get_shard_key(player_id)
    await app.state.redis.zadd(shard_key, {player_id: data.score})
    return {
        "player_id": player_id,
        "score": data.score,
        "status": "updated",
        "shard": shard_key,
    }


@app.get("/leaderboard")
async def get_leaderboard(top: int = 100):
    # Batch all 120 shard reads into 1 pipeline round-trip per Redis leader
    async with app.state.redis.pipeline() as pipe:
        for i in range(NUM_SHARDS):
            pipe.zrevrange(f"leaderboard:shard:{i}", 0, top - 1, withscores=True)
        shard_results = await pipe.execute()

    all_players = [
        {"player_id": player_id, "score": score}
        for result in shard_results
        for player_id, score in result
    ]

    all_players.sort(key=lambda x: x["score"], reverse=True)
    global_top = all_players[:top]

    for rank, player in enumerate(global_top, start=1):
        player["rank"] = rank

    return {"leaderboard": global_top}


@app.get("/player/{player_id}/rank")
async def get_player_rank(player_id: str):
    shard_key = get_shard_key(player_id)
    score = await app.state.redis.zscore(shard_key, player_id)

    if score is None:
        raise HTTPException(status_code=404, detail="Player not found in leaderboard")

    # Batch all 120 ZCOUNT queries into 1 pipeline round-trip per Redis leader
    async with app.state.redis.pipeline() as pipe:
        for i in range(NUM_SHARDS):
            pipe.zcount(f"leaderboard:shard:{i}", f"({score}", "+inf")
        higher_scores_counts = await pipe.execute()

    global_rank = sum(higher_scores_counts) + 1

    return {
        "player_id": player_id,
        "rank": global_rank,
        "score": score,
    }