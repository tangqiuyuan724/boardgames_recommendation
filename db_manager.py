import logging
import time
from contextlib import contextmanager
from typing import Dict, List, Optional, Any, Set, Tuple

import psycopg2
from psycopg2 import pool
from psycopg2.extras import Json, execute_values

# ==========================================
# 日志配置 (可根据主程序需求调整)
# ==========================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s'
)
logger = logging.getLogger("DBManager")


class DBManager:
    """
    BGG 推荐系统数据库管理核心类。

    特性:
    1. 连接池 (Connection Pooling): 支持多线程并发。
    2. 自动事务 (Auto-Transaction): 使用上下文管理器处理 commit/rollback。
    3. 批量操作 (Batch Operations): 针对高频 IO 进行优化。
    4. 审计日志 (Audit Logging): 记录慢查询和操作结果。
    """

    def __init__(self, db_config: Dict[str, str]):
        """
        初始化数据库连接池。
        """
        self.min_conn = 1
        self.max_conn = 20

        # 【新增】构造连接参数，强制指定时区为 Asia/Shanghai
        # 这样无论服务器在哪里，读写的时间都是北京时间
        conn_kwargs = db_config.copy()
        conn_kwargs['options'] = '-c timezone=Asia/Shanghai'

        try:
            self.connection_pool = psycopg2.pool.ThreadedConnectionPool(
                self.min_conn,
                self.max_conn,
                **conn_kwargs  # 使用带有 timezone 的配置
            )
            logger.info(f"Database connection pool initialized (Timezone: Asia/Shanghai).")
        except Exception as e:
            logger.critical(f"Failed to initialize database pool: {e}")
            raise

    def close(self):
        """关闭连接池，释放资源"""
        if hasattr(self, 'connection_pool') and self.connection_pool:
            self.connection_pool.closeall()
            logger.info("Database connection pool closed.")

    @contextmanager
    def get_cursor(self):
        """
        上下文管理器：获取连接 -> 生成游标 -> 自动提交/回滚 -> 归还连接
        """
        conn = self.connection_pool.getconn()
        try:
            with conn:  # 开启事务块
                with conn.cursor() as cur:
                    yield cur
        except Exception as e:
            # 这里的 conn 会自动 rollback，只需记录错误
            logger.error(f"Database transaction failed: {e}")
            raise
        finally:
            self.connection_pool.putconn(conn)

    def _execute_with_log(self, cursor, sql: str, params: Any = None, query_name: str = "Query"):
        """
        内部辅助方法：带计时和日志功能的 SQL 执行器
        """
        start_time = time.time()
        try:
            cursor.execute(sql, params)
            duration = (time.time() - start_time) * 1000  # 毫秒

            # 慢查询阈值 (500ms)，超过则警告
            if duration > 500:
                logger.warning(f"SLOW QUERY [{query_name}]: {duration:.2f}ms. Rows affected: {cursor.rowcount}")
            else:
                logger.debug(f"[{query_name}] finished in {duration:.2f}ms. Rows affected: {cursor.rowcount}")

        except Exception as e:
            logger.error(
                f"Query [{query_name}] FAILED. Duration: {(time.time() - start_time) * 1000:.2f}ms.\nError: {e}")
            raise

    # ==========================================
    # 单条写入逻辑 (Upsert Pattern)
    # ==========================================

    def upsert_game(self, game_data: Dict[str, Any]) -> int:
        """
        插入或更新游戏信息。
        :return: 内部数据库 ID (games.id)
        """
        sql = """
              INSERT INTO games (bgg_id, name, year, mechanics, categories, stats, details) \
              VALUES (%(bgg_id)s, %(name)s, %(year)s, %(mechanics)s, %(categories)s, %(stats)s, %(details)s)
              ON CONFLICT (bgg_id) DO UPDATE SET name       = EXCLUDED.name,
                                                 year       = EXCLUDED.year,
                                                 mechanics  = EXCLUDED.mechanics,
                                                 categories = EXCLUDED.categories,
                                                 stats      = EXCLUDED.stats,
                                                 details    = EXCLUDED.details,
                                                 updated_at = NOW()
              RETURNING id; \
              """

        # 预处理：JSON 字段序列化
        params = game_data.copy()
        params['stats'] = Json(params.get('stats', {}))
        params['details'] = Json(params.get('details', {}))

        with self.get_cursor() as cur:
            self._execute_with_log(cur, sql, params, query_name=f"Upsert Game {params.get('bgg_id')}")
            return cur.fetchone()[0]

    def upsert_user(self, username: str, country: str = None) -> int:
        """
        插入或更新用户基础信息。
        :return: 内部数据库 ID (users.id)
        """
        sql = """
              INSERT INTO users (username, country)
              VALUES (%s, %s)
              ON CONFLICT (username) DO UPDATE SET country    = COALESCE(EXCLUDED.country, users.country),
                                                   updated_at = NOW()
              RETURNING id; \
              """
        with self.get_cursor() as cur:
            self._execute_with_log(cur, sql, (username, country), query_name="Upsert User")
            return cur.fetchone()[0]

    def log_api_response(self, endpoint: str, status_code: int, response_body: str):
        """记录原始 API 响应日志 (只读追加)"""
        sql = "INSERT INTO raw_api_logs (endpoint, status_code, response_body) VALUES (%s, %s, %s)"
        with self.get_cursor() as cur:
            # 日志表不一定要很详细的 debug log，直接执行即可
            cur.execute(sql, (endpoint, status_code, response_body))

    # ==========================================
    # 批量操作逻辑 (Batch Operations) - 核心性能优化
    # ==========================================

    def batch_upsert_reviews(self, reviews_data: List[Tuple[int, int, float, str]]) -> int:
        """
        批量插入评论。
        :param reviews_data: 列表 [(user_id, game_id, rating, comment), ...]
        :return: 成功处理的数量
        """
        if not reviews_data:
            return 0

        sql = """
              INSERT INTO reviews (user_id, game_id, rating, comment)
              VALUES \
              %s
        ON CONFLICT (user_id, game_id) \
              DO UPDATE SET
              rating = EXCLUDED.rating,
              comment \
              = EXCLUDED.comment,
            updated_at = NOW() \
              """

        with self.get_cursor() as cur:
            try:
                start_t = time.time()
                # page_size=1000 防止单条 SQL 过大
                execute_values(cur, sql, reviews_data, page_size=1000)
                duration = (time.time() - start_t) * 1000
                logger.info(f"Batch Upsert Reviews: {len(reviews_data)} items processed in {duration:.2f}ms.")
                return len(reviews_data)
            except Exception as e:
                logger.error(f"Batch Upsert Reviews Failed: {e}")
                raise

    def get_existing_game_ids(self, bgg_ids: List[int]) -> Set[int]:
        """
        批量查询已存在的游戏 BGG ID。用于爬虫去重。
        """
        if not bgg_ids:
            return set()

        sql = "SELECT bgg_id FROM games WHERE bgg_id = ANY(%s)"
        with self.get_cursor() as cur:
            self._execute_with_log(cur, sql, (bgg_ids,), query_name="Check Existing Games")
            return set(row[0] for row in cur.fetchall())

    def batch_register_users(self, usernames: List[str]) -> Dict[str, int]:
        """
        批量注册用户并返回映射表。
        逻辑: 尝试批量插入 -> 批量查询所有 ID
        :return: {username: internal_id}
        """
        if not usernames:
            return {}

        unique_users = list(set(usernames))

        # 1. 批量插入 (忽略已存在的)
        insert_sql = "INSERT INTO users (username) VALUES %s ON CONFLICT (username) DO NOTHING"
        # execute_values 需要 list of tuples
        insert_values = [(u,) for u in unique_users]

        # 2. 批量查询 ID
        select_sql = "SELECT username, id FROM users WHERE username = ANY(%s)"

        with self.get_cursor() as cur:
            try:
                # Step 1: Register
                execute_values(cur, insert_sql, insert_values)

                # Step 2: Resolve IDs
                cur.execute(select_sql, (unique_users,))
                result = {row[0]: row[1] for row in cur.fetchall()}

                logger.debug(f"Batch resolved {len(result)} users.")
                return result
            except Exception as e:
                logger.error(f"Batch user registration failed: {e}")
                raise

    def get_all_game_ids(self) -> Set[int]:
        """
        获取数据库中所有已存储的游戏 ID。
        用于断点续传：启动时加载所有 ID，跳过已存在的 Batch。
        """
        sql = "SELECT bgg_id FROM games"
        with self.get_cursor() as cur:
            self._execute_with_log(cur, sql, query_name="Fetch All IDs")
            # 将结果转换为集合 set，方便快速查找
            # row[0] 是 bgg_id
            return set(row[0] for row in cur.fetchall())


    def get_target_game_ids(self, min_ratings: int = 500) -> List[int]:
        """
        获取需要抓取评论的游戏 ID 列表。
        策略：只抓取热度超过 min_ratings 的游戏，按热度从高到低排序。
        """
        sql = """
              SELECT bgg_id
              FROM games
              WHERE (stats ->> 'users_rated')::int >= %s
              ORDER BY (stats ->> 'users_rated')::int DESC; \
              """
        with self.get_cursor() as cur:
            cur.execute(sql, (min_ratings,))
            return [row[0] for row in cur.fetchall()]

    def upsert_reviews_batch(self, game_bgg_id: int, reviews_data: List[dict]):
        """
        批量处理：先确保 User 存在，再插入 Review。
        修复了 "ON CONFLICT DO UPDATE command cannot affect row a second time" 错误。
        """
        if not reviews_data:
            return

        with self.get_cursor() as cur:
            # 1. 提取用户名并去重
            # 使用 set 去重，防止同一批数据里同一个用户出现两次
            usernames = list(set(r['username'] for r in reviews_data))

            from psycopg2.extras import execute_values

            # 2. 批量插入 Users (忽略已存在的)
            user_values = [(u,) for u in usernames]
            execute_values(cur, """
                                INSERT INTO users (username)
                                VALUES
                                %s
                ON CONFLICT (username)
                                DO NOTHING
                                """, user_values)

            # 3. 获取 User IDs 映射 {username: id}
            cur.execute("SELECT username, id FROM users WHERE username = ANY(%s)", (usernames,))
            user_map = {row[0]: row[1] for row in cur.fetchall()}

            # 4. 获取当前游戏的内部 ID
            cur.execute("SELECT id FROM games WHERE bgg_id = %s", (game_bgg_id,))
            res = cur.fetchone()
            if not res:
                logger.error(f"Game BGG_ID {game_bgg_id} not found in DB!")
                return
            internal_game_id = res[0]

            # 5. 准备 Reviews 数据 (关键修复：Python 层去重)
            # -------------------------------------------------------
            # 使用字典来去重：key=user_id。
            # 如果同一个用户在这一页出现了两次，后出现的会覆盖前面的，
            # 从而保证传给 SQL 的列表中，每个 user_id 是唯一的。
            unique_reviews_map = {}

            for r in reviews_data:
                u_id = user_map.get(r['username'])
                if u_id:
                    unique_reviews_map[u_id] = (
                        u_id,
                        internal_game_id,
                        r['rating'],
                        r['comment']
                    )

            # 将字典的值转回列表
            review_values = list(unique_reviews_map.values())
            # -------------------------------------------------------

            # 6. 批量插入 Reviews
            sql_reviews = """
                          INSERT INTO reviews (user_id, game_id, rating, comment)
                          VALUES \
                          %s
                ON CONFLICT (user_id, game_id)
                          DO UPDATE SET
                          rating = EXCLUDED.rating,
                          comment \
                          = EXCLUDED.comment,
                    updated_at = NOW() \
                          """

            if review_values:
                execute_values(cur, sql_reviews, review_values)

    def get_users_missing_country(self, limit: int = 1000) -> List[str]:
        """
        获取 country 字段为空的用户名列表。
        限制数量以免一次加载太多内存。
        """
        sql = """
              SELECT username
              FROM users
              WHERE country IS NULL
              ORDER BY updated_at ASC -- 优先抓取很久没更新的用户
              LIMIT %s; \
              """
        with self.get_cursor() as cur:
            cur.execute(sql, (limit,))
            return [row[0] for row in cur.fetchall()]

    def update_user_profiles_batch(self, user_profiles: List[dict]):
        """
        批量更新用户信息 (country)。
        """
        if not user_profiles:
            return

        # profile 结构: {'username': 'xxx', 'country': 'China'}

        sql = """
              UPDATE users
              SET country    = v.country,
                  updated_at = NOW()
              FROM (VALUES %s) AS v(username, country)
              WHERE users.username = v.username; \
              """

        # 将字典转换为元组列表 [(name, country), (name, country)...]
        # 注意：如果 API 没返回 country，我们将其设为 'Unknown' 或空字符串
        # 这样下次 country IS NULL 就不会再查它了，防止死循环
        values = []
        for u in user_profiles:
            country_val = u.get('country') or "Unknown"  # 设为 Unknown 避免重复抓取
            values.append((u['username'], country_val))

        from psycopg2.extras import execute_values

        with self.get_cursor() as cur:
            execute_values(cur, sql, values)