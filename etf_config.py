"""Authoritative ETF universe and API configuration for the ETF Turnover Tracker."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ETFItem:
    code: str
    tcode: str
    exchange: str  # "SH" or "SZ"
    em_secid: str  # "1.510300" or "0.159915"
    name: str
    index: str
    group: str  # "core" or "watch"
    huijin_yi: float  # 2025 annual report Huijin holding (亿份)


ETFS: list[ETFItem] = [
    # 汪汪队重点关注 (core, 20只 — 2025年报中央汇金前十大持有人口径)
    ETFItem("510300", "sh510300", "SH", "1.510300", "沪深300ETF华泰柏瑞", "沪深300", "core", 735.13),
    ETFItem("510310", "sh510310", "SH", "1.510310", "沪深300ETF易方达", "沪深300", "core", 558.94),
    ETFItem("510050", "sh510050", "SH", "1.510050", "上证50ETF华夏", "上证50", "core", 487.59),
    ETFItem("510330", "sh510330", "SH", "1.510330", "沪深300ETF华夏", "沪深300", "core", 420.28),
    ETFItem("159919", "sz159919", "SZ", "0.159919", "沪深300ETF嘉实", "沪深300", "core", 354.98),
    ETFItem("512100", "sh512100", "SH", "1.512100", "中证1000ETF南方", "中证1000", "core", 221.69),
    ETFItem("588080", "sh588080", "SH", "1.588080", "科创50ETF易方达", "科创50", "core", 216.07),
    ETFItem("159915", "sz159915", "SZ", "0.159915", "创业板ETF易方达", "创业板指", "core", 170.20),
    ETFItem("510500", "sh510500", "SH", "1.510500", "中证500ETF南方", "中证500", "core", 142.17),
    ETFItem("159845", "sz159845", "SZ", "0.159845", "中证1000ETF华夏", "中证1000", "core", 137.26),
    ETFItem("560010", "sh560010", "SH", "1.560010", "中证1000ETF广发", "中证1000", "core", 105.50),
    ETFItem("510180", "sh510180", "SH", "1.510180", "上证180ETF华安", "上证180", "core", 52.32),
    ETFItem("159629", "sz159629", "SZ", "0.159629", "中证1000ETF富国", "中证1000", "core", 36.34),
    ETFItem("510230", "sh510230", "SH", "1.510230", "金融ETF国泰", "上证180金融", "core", 25.64),
    ETFItem("159922", "sz159922", "SZ", "0.159922", "中证500ETF嘉实", "中证500", "core", 23.11),
    ETFItem("512500", "sh512500", "SH", "1.512500", "中证500ETF华夏", "中证500", "core", 20.51),
    ETFItem("515800", "sh515800", "SH", "1.515800", "中证800ETF汇添富", "中证800", "core", 13.08),
    ETFItem("159952", "sz159952", "SZ", "0.159952", "创业板ETF广发", "创业板指", "core", 10.91),
    ETFItem("588050", "sh588050", "SH", "1.588050", "科创50ETF工银", "科创50", "core", 9.70),
    ETFItem("159901", "sz159901", "SZ", "0.159901", "深证100ETF易方达", "深证100", "core", 7.19),
    # 扩展观察 (watch, 4只)
    ETFItem("588000", "sh588000", "SH", "1.588000", "科创50ETF华夏", "科创50", "watch", 0.0),
    ETFItem("512050", "sh512050", "SH", "1.512050", "A500ETF华夏", "中证A500", "watch", 0.0),
    ETFItem("159338", "sz159338", "SZ", "0.159338", "中证A500ETF国泰", "中证A500", "watch", 0.0),
    ETFItem("159339", "sz159339", "SZ", "0.159339", "A500ETF银华", "中证A500", "watch", 0.0),
]

ETF_BY_CODE = {e.code: e for e in ETFS}
SH_CODES = [e.code for e in ETFS if e.exchange == "SH"]
SZ_CODES = [e.code for e in ETFS if e.exchange == "SZ"]
CORE_CODES = [e.code for e in ETFS if e.group == "core"]

HUIJIN_BASIS = (
    "Wind 统计 2025 年报中央汇金前十大持有人口径持仓份额（亿份，2026-03 披露）。"
    "这是最后一次公开实名披露：证监会 2026-03-13 发布《公开募集证券投资基金信息披露内容与格式准则第2号—定期报告的内容与格式》，"
    "2026-05-01 起施行，删除上市基金列示前十名持有人的强制条款；2026 年中报、三季报均不再披露，"
    "仅保留匿名的「单一投资者≥20%」风险提示。此后公开渠道无法验证汇金当前持仓，本名单仅为历史标签。"
)

DATA_SOURCE = (
    "实时行情：腾讯行情 qt.gtimg.cn；日度官方份额：上交所 query.sse.com.cn + 深交所 szse.cn (scsj_fund_jjgm)；"
    "日 K 成交额：东方财富 push2his.eastmoney.com（新浪备用）；日内成交分布：新浪 5 分钟 K 线 quotes.sina.cn"
)
