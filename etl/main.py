import os
from classes.MQTTDrainClient import MQTTDrainClient
from classes.DBLoader import DBLoader
from dotenv import load_dotenv
import logging

load_dotenv()

logging_level = os.getenv("LOGGING_LEVEL", "DEBUG")

logging.basicConfig(
    level=logging_level,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

df = MQTTDrainClient(timeout_s=10).run()

loader = DBLoader()
loader.load_dataframe(df, table="telemetry", if_exists="append")
