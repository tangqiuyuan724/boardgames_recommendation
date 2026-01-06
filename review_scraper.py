import asyncio
import logging
import random
import math
from typing import List, Dict, Any

import aiohttp
from lxml import etree
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from config import Config
from db_manager import DBManager

# 复用之前的 RateLimiter (如果不复用，请把之前的 RateLimiter 代码贴进来或放到单独的 utils.py)
# 这里假设你把 RateLimiter 放在了 bgg_scraper.py 或 utils.py，这里为了完整性再写一次
import time

from utils import RateLimiter


logger = logging.getLogger("ReviewScraper")


class ReviewClient:
    BASE_URL = "https://boardgamegeek.com/xmlapi2/thing"

    def __init__(self, session: aiohttp.ClientSession, limiter: RateLimiter):
        self.session = session
        self.limiter = limiter

    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2, min=4, max=30),
        retry=retry_if_exception_type((aiohttp.ClientError, asyncio.TimeoutError))
    )
    async def fetch_reviews_page(self, bgg_id: int, page: int) -> str:
        await self.limiter.wait()

        params = {
            "id": str(bgg_id),
            "ratingcomments": 1,  # 开启评论
            "page": str(page),
            "pagesize": 100  # 官方上限 100
        }

        async with self.session.get(self.BASE_URL, params=params) as response:
            if response.status == 429:
                logger.warning("⚠️ 触发限流 (429). Retrying...")
                raise aiohttp.ClientError("Rate Limit")
            response.raise_for_status()
            return await response.text()


class ReviewParser:
    @staticmethod
    def parse_page(xml_text: str) -> (int, List[Dict]):
        """
        返回: (总评论数, 评论列表)
        """
        reviews = []
        total_items = 0

        try:
            root = etree.fromstring(xml_text.encode('utf-8'))
            item = root.find("item")
            if item is None:
                return 0, []

            # 获取总评论数 (用于判断是否还有下一页)
            comments_tag = item.find("comments")
            if comments_tag is not None:
                total_items = int(comments_tag.get("totalitems") or 0)

                for comment in comments_tag.xpath("comment"):
                    try:
                        rating_val = comment.get("rating")
                        username = comment.get("username")

                        # 只有当有评分且有用户名时才有效
                        if rating_val and username:
                            reviews.append({
                                "username": username,
                                "rating": float(rating_val),
                                "comment": comment.get("value", ""),
                                # "date": ... (BGG XML API 居然不返回评论日期，这很遗憾，只能用当前时间)
                            })
                    except ValueError:
                        continue

        except Exception as e:
            logger.error(f"XML Parsing Error: {e}")

        return total_items, reviews


import math


# 确保头部引入了 math

async def worker_game_reviews(queue: asyncio.Queue, db: DBManager, session: aiohttp.ClientSession,
                              limiter: RateLimiter):
    client = ReviewClient(session, limiter)

    while True:
        bgg_id = await queue.get()
        logger.info(f"▶️ [探测] 正在获取游戏 {bgg_id} 的元数据...")

        try:
            # 1. 抓取第 1 页 (获取 total_items)
            xml_text = await client.fetch_reviews_page(bgg_id, 1)
            total_items, reviews_p1 = ReviewParser.parse_page(xml_text)

            if total_items == 0:
                logger.warning(f"游戏 {bgg_id} 没有评论。")
                queue.task_done()
                continue

            # 2. 入库第 1 页 (通常是最高分或最新，必须保留)
            if reviews_p1:
                db.upsert_reviews_batch(bgg_id, reviews_p1)

            # 3. 计算并规划采样页码
            total_pages = math.ceil(total_items / 100)

            if total_pages > 1:
                pages_to_fetch = []

                if total_pages <= Config.MAX_PAGES_PER_GAME:
                    # 如果总页数很少 (比如只有3页)，那就全抓
                    pages_to_fetch = list(range(2, total_pages + 1))
                else:
                    # 🔥 核心算法：等距采样 (Uniform Spacing)
                    # 我们希望在 [2, total_pages] 之间取 N-1 个点
                    # 例如总页数 100，还需抓 4 页。
                    # 步长 = (100 - 2) / 3 ≈ 32
                    # 结果: [25, 57, 89, 100] (大概分布)

                    # 无论如何，最后一页(最低分)通常很有价值，建议保留
                    pages_to_fetch.append(total_pages)

                    # 中间填补剩余名额
                    remaining_slots = Config.MAX_PAGES_PER_GAME - 2  # 减去第1页和最后1页

                    if remaining_slots > 0:
                        # 在 2 和 total_pages 之间生成均匀间隔
                        step = (total_pages - 2) / (remaining_slots + 1)
                        for i in range(1, remaining_slots + 1):
                            next_page = int(2 + i * step)
                            # 去重保护
                            if next_page not in pages_to_fetch and next_page != total_pages:
                                pages_to_fetch.append(next_page)

                    # 排序，好看一点
                    pages_to_fetch.sort()

                logger.info(f"游戏 {bgg_id}: 总 {total_pages} 页. 📊 均匀采样分布: {pages_to_fetch}")

                # 4. 并发抓取
                tasks = []
                for p in pages_to_fetch:
                    tasks.append(client.fetch_reviews_page(bgg_id, p))

                if tasks:
                    pages_xml = await asyncio.gather(*tasks, return_exceptions=True)

                    for i, result in enumerate(pages_xml):
                        if isinstance(result, Exception):
                            logger.error(f"  ❌ 游戏 {bgg_id} 采样页失败: {result}")
                            continue

                        _, page_reviews = ReviewParser.parse_page(result)
                        if page_reviews:
                            db.upsert_reviews_batch(bgg_id, page_reviews)

            # 5. 打卡完成
            logger.info(f"✅ 游戏 {bgg_id} 采样处理完毕。")

        except Exception as e:
            logger.error(f"💥 游戏 {bgg_id} 任务崩溃: {e}")

        finally:
            queue.task_done()

async def main():
    # 初始化
    db = DBManager(Config.DB_CONFIG)
    limiter = RateLimiter(min_interval=2.0,logger=logger)  # 全局限流：2秒一次请求

    # 1. 获取目标游戏列表
    # logger.info("🔍 正在从数据库获取待抓取的热门游戏列表...")
    # target_ids = db.get_target_game_ids(min_ratings=Config.MIN_RATINGS_THRESHOLD)
    target_ids=[240980, 63628, 374173, 163968, 140, 352515, 122298, 88, 269210, 295374, 266083, 891, 227935, 356123, 175155, 284435, 327, 285192, 300877, 357563, 284378, 7854, 305096, 1269, 33160, 162082, 228341, 234487, 51, 66589, 295770, 5404, 200147, 250458, 59946, 144344, 27708, 413246, 2083, 624, 66362, 188866, 128671, 20963, 25417, 169124, 366161, 163602, 28086, 329465, 294484, 265188, 30933, 314040, 10, 15363, 27746, 24310, 24068, 1234, 171273, 2389, 271055, 227789, 291572, 14105, 17329, 24508, 72287, 13823, 13308, 339789, 24181, 21882, 131366, 590, 46, 270673, 1293, 385529, 105134, 204027, 128271, 182631, 681, 245476, 85256, 311193, 232918, 121408, 27173, 13004, 7717, 299252, 31730, 245934, 929, 345584, 400314, 175324, 59294, 56692, 2281, 105551, 7805, 137297, 138788, 182134, 331106, 30380, 2842, 2952, 12002, 195539, 2987, 11170, 318184, 2392, 284742, 915, 319966, 66056, 295895, 40628, 22345, 232219, 351040, 526, 253664, 21523, 283948, 36946, 356033, 283393, 248562, 193042, 224783, 241724, 475, 826, 217449, 307002, 233312, 2093, 40793, 79828, 20437, 379078, 2394, 101721, 173, 269144, 201921, 242574, 367966, 303057, 310100, 148951, 270844, 2448, 143519, 244711, 125678, 328479, 216459, 96913, 180020, 383179, 166669, 251678, 175640, 216600, 359970, 236191, 22827, 396790, 194880, 176229, 161614, 97903, 71, 323612, 55670, 233247, 222509, 159508, 350933, 253284, 90419, 266830, 192458, 156546, 39938, 299169, 268620, 232414, 229220, 304420, 257, 105, 146278, 2407, 110277, 1829, 256916, 203417, 379629, 170416, 156858, 220520, 4143, 54138, 54625, 127024, 258036, 246684, 134726, 234277, 171233, 3201, 202408, 342070, 36932, 191925, 162007, 191977, 102548, 429293, 192457, 770, 109276, 140933, 372559, 218121, 112686, 27710, 2593, 353545, 264241, 200077, 286749, 334065, 242639, 30539, 245655, 203416, 213893, 238992, 213460, 340466, 124172, 239464, 201825, 228504, 302723, 284653, 411567, 260428, 66356, 34585, 272738, 29387, 72321, 368173, 300322, 58281, 136991, 139976, 302520, 194626, 230080, 71836, 22141, 18833, 8051, 301880, 258210, 559, 325494, 143986, 65781, 41916, 91872, 155624, 181530, 146439, 163, 38054, 193621, 351913, 218417, 177478, 174660, 176734, 25021, 251661, 336794, 49, 50750, 297030, 15364, 137269, 369880, 233020, 216734, 156566, 204305, 365258, 137408, 196326, 163166, 203427, 33604, 353288, 350316, 380607, 15817, 262215, 39953, 167400, 318243, 170561, 304051, 212402, 337627, 193214, 2955, 1345, 226320, 134253, 42452, 393325, 227072, 223770, 149155, 1353, 105593, 195314, 302260, 181810, 181687, 10093, 5716, 47185, 12995, 204135, 252929, 121410, 44163, 219215, 198454, 21050, 134352, 204472, 2136, 293296, 16395, 230253, 375651, 176165, 314503, 904, 346965, 199, 3699, 244536, 256952, 17223, 293141, 108687, 202426, 121, 390092, 1, 343905, 102104, 242, 355093, 29223, 276498, 355483, 297562, 1382, 421, 39351, 40765, 103886, 206941, 436217, 218333, 329500, 157809, 9446, 154246, 206931, 144592, 251412, 168584, 157526, 271601, 142379, 241451, 67877, 153065, 157403, 152162, 187617, 126792, 714, 148575, 712, 244331, 233961, 197443, 322708, 163745, 8125, 2346, 333255, 54137, 815, 25071, 334986, 256680, 328565, 244115, 145659, 160069, 315767, 276894, 297978, 151347, 198740, 181521, 205359, 91, 179172, 36345, 58421, 244995, 13642, 65532, 275467, 113997, 256730, 254386, 120, 217861, 270970, 5894, 226522, 193558, 331787, 301767, 1897, 387378, 140603, 2386, 121297, 179572, 172931, 217085, 18803, 142326, 436126, 316412, 346501, 244271, 221, 4636, 211534, 554, 170771, 82168, 205597, 111341, 358661, 207336, 155969, 143515, 391137, 297129, 8989, 240196, 119, 5048, 28, 235488, 70512, 12962, 2165, 17053, 10640, 230244, 66505, 170624, 248490, 202670, 42776, 113401, 231581, 1403, 87890, 154809, 172933, 43528, 271518, 364011, 283864, 104710, 9440, 943, 4095, 230914, 62227, 63975, 257614, 332686, 338834, 169255, 5432, 384213, 119432, 123570, 245643, 32125, 359609, 119788, 28259, 385610, 171669, 253499, 552, 287084, 420033, 16747, 234, 4324, 42052, 400602, 158900, 292375, 494, 27364, 175621, 284189, 326494, 26990, 286751, 361545]
    logger.info(f"📚 共找到 {len(target_ids)} 个热门游戏需要抓取评论。")
    if not target_ids:
        logger.info("没有符合条件的游戏。请先运行 bgg_scraper.py 抓取游戏元数据。")
        return

    # 2. 填充队列
    queue = asyncio.Queue()
    for bid in target_ids:
        queue.put_nowait(bid)

    # 3. 启动 Workers
    # 建议并发数不要太高，因为翻页请求量很大
    concurrency = Config.BGG_CONCURRENCY

    async with aiohttp.ClientSession(headers=Config.HEADERS) as session:
        workers = []
        for i in range(concurrency):
            task = asyncio.create_task(worker_game_reviews(queue, db, session, limiter))
            workers.append(task)

        await queue.join()

        for task in workers:
            task.cancel()

    db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass