import os
import logging
from dotenv import load_dotenv

# 加载 .env 文件
load_dotenv(override=True)

class Config:
    # 数据库配置
    DB_CONFIG = {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": os.getenv("DB_PORT", "5432"),
        "database": os.getenv("DB_NAME", "bgg_recsys"),
        "user": os.getenv("DB_USER"),
        "password": os.getenv("DB_PASSWORD"),
    }

    # 爬虫配置
    BGG_CONCURRENCY = int(os.getenv("BGG_CONCURRENCY", 3))
    START_ID = int(os.getenv("START_ID", 1))
    END_ID = int(os.getenv("END_ID", 100))
    MAX_PAGES_PER_GAME = int(os.getenv("MAX_PAGES_PER_GAME", 2))
    MIN_RATINGS_THRESHOLD = int(os.getenv("MIN_RATINGS_THRESHOLD", 20000))
    USER_BATCH_SIZE = int(os.getenv("USER_BATCH_SIZE", 20))
    GAMES_BATCH_SIZE = int(os.getenv("GAMES_BATCH_SIZE", 20))
    FORCE_UPDATE = os.getenv("FORCE_UPDATE", "False").lower() == "true"

    # Headers 配置
    AUTH_TOKEN = os.getenv("BGG_AUTH_TOKEN")  # 可选

    # 构造默认 Headers 字典
    HEADERS = {
        "Accept": "application/xml, text/xml",
        "Accept-Encoding": "gzip, deflate"  # 压缩传输，节省带宽
    }
    # 如果配置了 Token，自动加入
    if AUTH_TOKEN:
        HEADERS["Authorization"] = AUTH_TOKEN

    # 安全检查
    if not DB_CONFIG["user"] or not DB_CONFIG["password"]:
        raise ValueError("❌ 错误: 未在 .env 文件中找到数据库用户名或密码！")

# 配置日志格式
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - [%(name)s] - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)