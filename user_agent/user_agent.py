from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from user_agents import parse
from urllib.parse import urlparse

def parse_browser(ua):
    user_agent = parse(ua)
    return user_agent.browser.family

def parse_os(ua):
    user_agent = parse(ua)
    return user_agent.os.family

def parse_country(url):
    if url is None or str(url).strip() == "":
        return "Unknown"

    try:
        user_agent = urlparse(url)
        hostname = user_agent.hostname

        if not hostname:
            return "unknown"

        country = hostname.split('.')[-1].lower()
        return country
    except Exception:
        return "Unknown"

parse_browser_udf = udf(parse_browser, returnType=StringType())
parse_os_udf = udf(parse_os, returnType=StringType())
parse_country_udf = udf(parse_country, returnType=StringType())

