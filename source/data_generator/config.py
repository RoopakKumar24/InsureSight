import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(Path(__file__).parent / ".env")

DB_CONFIG = {
    "host": os.getenv("MYSQL_HOST", "localhost"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "database": os.getenv("MYSQL_DATABASE", "insuresight"),
    "user": os.getenv("MYSQL_USER", "insuresight_user"),
    "password": os.getenv("MYSQL_PASSWORD", ""),
}

CUSTOMER_COUNT = int(os.getenv("CUSTOMER_COUNT", "100"))
POLICY_COUNT = int(os.getenv("POLICY_COUNT", "150"))
CLAIM_COUNT = int(os.getenv("CLAIM_COUNT", "200"))
RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))
