import asyncio
import logging
import random
import time
from typing import List, Dict, Any

import aiohttp
from lxml import etree
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

# 引入自定义模块
from config import Config
from db_manager import DBManager
from utils import RateLimiter

logger = logging.getLogger("BGGScraper")

class BGGClient:
    """处理与 BoardGameGeek API 的网络交互"""
    BASE_URL = "https://boardgamegeek.com/xmlapi2/thing"

    def __init__(self, session: aiohttp.ClientSession, limiter: RateLimiter):
        self.session = session
        self.limiter = limiter

    @retry(
        stop=stop_after_attempt(10),
        wait=wait_exponential(multiplier=2, min=4, max=20),
        retry=retry_if_exception_type((aiohttp.ClientError, asyncio.TimeoutError))
    )
    async def fetch_batch(self, bgg_ids: List[int]) -> str:
        """
        批量获取游戏数据。
        包含: 自动重试 (Retry), 限流退避 (Backoff), 状态检查.
        """
        # 在发请求前，先通过限流器检查
        await self.limiter.wait()

        ids_str = ",".join(map(str, bgg_ids))
        params = {
            "id": ids_str,
            "stats": 1,  # 必须开启以获取排名和评分
            "type": "boardgame"  # 仅抓取桌游本体
        }

        async with self.session.get(self.BASE_URL, params=params) as response:
            if response.status == 429:
                logger.warning("⚠️  触发限流 (429). 正在重试...")
                raise aiohttp.ClientError("Rate Limit Hit")

            response.raise_for_status()
            text = await response.text()

            # BGG 特有的排队机制
            if "Please try again later" in text:
                logger.warning("⏳ BGG 正在生成统计数据 (Queued). 稍后重试...")
                raise aiohttp.ClientError("BGG Queued")

            return text


class XMLParser:
    """将 BGG XML 解析为符合 DB Schema 的 Python 字典"""

    @staticmethod
    def parse_games(xml_text: str) -> List[Dict[str, Any]]:
        results = []
        try:
            root = etree.fromstring(xml_text.encode('utf-8'))

            for item in root.xpath('item'):
                try:
                    bgg_id = int(item.get('id'))

                    # --- 1. 基础信息 ---
                    name_tag = item.find("name[@type='primary']")
                    name = name_tag.get('value') if name_tag is not None else "Unknown"

                    year_tag = item.find("yearpublished")
                    year_val = year_tag.get('value') if year_tag is not None else None
                    # 允许负数年份(BC), 过滤非数字
                    year = int(year_val) if year_val and year_val.lstrip('-').isdigit() else None

                    # --- 2. 列表数据 ---
                    mechanics = [l.get('value') for l in item.xpath("link[@type='boardgamemechanic']")]
                    categories = [l.get('value') for l in item.xpath("link[@type='boardgamecategory']")]

                    # --- 3. JSONB: 详情 (Details) ---
                    details = {
                        "description": item.findtext("description", ""),
                        "min_players": int(item.find("minplayers").get("value") or 0),
                        "max_players": int(item.find("maxplayers").get("value") or 0),
                        "play_time": int(item.find("playingtime").get("value") or 0),
                        "min_age": int(item.find("minage").get("value") or 0),
                        "designers": [l.get('value') for l in item.xpath("link[@type='boardgamedesigner']")],
                        "publishers": [l.get('value') for l in item.xpath("link[@type='boardgamepublisher']")]
                    }

                    # --- 4. JSONB: 统计 (Stats) ---
                    stats = {}
                    ratings = item.find("statistics/ratings")
                    if ratings is not None:
                        # 辅助函数：安全转浮点
                        def safe_float(tag_name):
                            val = ratings.find(f"{tag_name}").get("value")
                            return float(val) if val and val.replace('.', '', 1).isdigit() else 0.0

                        stats['average_rating'] = safe_float("average")
                        stats['bayes_average'] = safe_float("bayesaverage")
                        stats['users_rated'] = int(ratings.find("usersrated").get("value") or 0)
                        stats['weight'] = safe_float("averageweight")

                        # 排名
                        rank_tag = ratings.find("ranks/rank[@name='boardgame']")
                        if rank_tag is not None:
                            rank_val = rank_tag.get("value")
                            stats['rank'] = int(rank_val) if rank_val.isdigit() else None

                    # 构造最终对象
                    game_data = {
                        "bgg_id": bgg_id,
                        "name": name,
                        "year": year,
                        "mechanics": mechanics,
                        "categories": categories,
                        "stats": stats,
                        "details": details
                    }
                    results.append(game_data)

                except Exception as e:
                    logger.error(f"❌ 解析单个游戏失败 (ID: {item.get('id')}): {e}")
                    continue

        except Exception as e:
            logger.error(f"❌ XML 格式严重错误: {e}")

        return results


async def worker(name: str, queue: asyncio.Queue, db: DBManager, session: aiohttp.ClientSession, limiter: RateLimiter):
    """消费者 Worker: 领任务 -> 下载 -> 解析 -> 入库"""
    client = BGGClient(session,limiter)

    while True:
        batch_ids = await queue.get()
        try:
            # 1. 检查这些 ID 是否已存在 (增量更新可跳过，全量更新则覆盖)
            existing_ids = db.get_existing_game_ids(batch_ids)
            # ids_to_fetch = [bid for bid in batch_ids if bid not in existing_ids]

            # 这里默认全部重新抓取 (Upsert 会处理更新)
            ids_to_fetch = batch_ids

            if not ids_to_fetch:
                queue.task_done()
                continue

            # 2. 抓取与解析
            xml_text = await client.fetch_batch(ids_to_fetch)
            games = XMLParser.parse_games(xml_text)

            # 3. 入库
            if games:
                count = 0
                for game in games:
                    # 调用 db_manager.py 中的 upsert
                    db.upsert_game(game)
                    count += 1
                logger.info(f"✅ Worker-{name}: 成功保存 {count} 个游戏 (Batch Start: {batch_ids[0]})")
            else:
                logger.debug(f"Worker-{name}: Batch {batch_ids[0]} 为空 (可能是扩展包或无效ID)")

        except Exception as e:
            logger.error(f"💥 Worker-{name} 在 Batch {batch_ids[0]} 崩溃: {e}")
            # 在实际生产中，可能需要将失败的 batch 放回队列或死信队列
        finally:
            queue.task_done()

async def main():
    logger.info("🚀 BGG Scraper 启动...")

    # 1. 初始化数据库连接
    try:
        db = DBManager(Config.DB_CONFIG)
    except Exception as e:
        logger.critical(f"无法连接数据库: {e}")
        return

    # === 断点续传核心逻辑开始 ===
    existing_ids = set()
    if not Config.FORCE_UPDATE:
        logger.info("🔍 正在检查断点 (获取已存 ID)...")
        existing_ids = db.get_all_game_ids()
        logger.info(f"📚 数据库中已有 {len(existing_ids)} 个游戏。")
    else:
        logger.info("🔥 强制更新模式已开启: 将覆盖所有现有数据。")
    # === 断点续传核心逻辑结束 ===

    # 2. 创建任务队列
    queue = asyncio.Queue()

    # 生成 ID 批次
    batch_size = Config.GAMES_BATCH_SIZE
    total_batches = 0
    skipped_batches = 0

    for i in range(Config.START_ID, Config.END_ID + 1, batch_size):
        # 生成当前批次的 ID 列表 [1, 2, ... 20]
        batch_ids = list(range(i, min(i + batch_size, Config.END_ID + 1)))

        if not batch_ids:
            continue

        # 检查是否跳过
        # 逻辑：如果这一批 ID *全部* 都在 existing_ids 里，我们就跳过
        if not Config.FORCE_UPDATE and all(bid in existing_ids for bid in batch_ids):
            skipped_batches += 1
            continue

        # 如果有缺失，或者开启了强制更新，则加入队列
        queue.put_nowait(batch_ids)
        total_batches += 1

    logger.info(f"📋 任务规划完毕:")
    logger.info(f"   - 跳过批次: {skipped_batches} (已存在)")
    logger.info(f"   - 待抓批次: {total_batches} (新增/补漏)")

    if total_batches == 0:
        logger.info("🎉 没有新数据需要抓取！程序退出。")
        db.close()
        return
    # === 初始化全局限流器 ===
    # 限制每 2 秒最多发 1 个请求 (非常安全)
    # 即使有 10 个 Worker，它们也会排队，不会触发 429
    global_limiter = RateLimiter(min_interval=2.0,logger=logger)
    # 3. 启动并发 Workers
    # 将 headers 传入 session
    async with aiohttp.ClientSession(headers=Config.HEADERS) as session:
        workers = []
        for i in range(Config.BGG_CONCURRENCY):
            task = asyncio.create_task(worker(f"0{i + 1}", queue, db, session, global_limiter))
            workers.append(task)

        await queue.join()

        for task in workers:
            task.cancel()

    db.close()
    logger.info("🎉 所有任务已完成！")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("用户手动停止爬虫。")