"""
GeoIntel RSS Aggregator — 50 ta manbani birlashtirib, yagona docs/feed.xml yaratadi.
GitHub Actions orqali har 15 daqiqada avtomatik ishga tushadi.

Talab qilinadigan kutubxonalar (requirements.txt'da):
feedparser, feedgen, requests, trafilatura

Nima qiladi:
  1. 50 ta manbadan yangiliklarni parallel yuklaydi.
  2. Matnni HTML va ortiqcha yozuvlardan ("The post ... appeared first on ...") tozalaydi.
  3. Mavzuga aloqasiz xabarlarni (video, podkast, shaxsiy moliya va h.k.) olib tashlaydi.
  4. Dublikatlarni LINK bo'yicha ham, SARLAVHA MA'NOSI bo'yicha ham olib tashlaydi.
  5. Har bir YANGI xabar uchun maqolaning TO'LIQ matnini bir marta yuklab oladi
     (keyingi ishga tushishlarda eski feed.xml keshdan olinadi, qayta yuklanmaydi).
  6. Eng yangi xabar tepada bo'lishi uchun tartiblaydi.
  7. Natija kam bo'lsa, eski feed.xml'ni buzmaydi.

Quyidagi sozlamalarni (ro'yxatlarni) GitHub'ning o'zida tahrirlash mumkin.
"""

import calendar
import hashlib
import html
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from html.parser import HTMLParser
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import requests
from feedgen.feed import FeedGenerator

try:
    import trafilatura
except ImportError:  # trafilatura o'rnatilmagan bo'lsa ham skript ishlaydi (faqat qisqa matn bilan)
    trafilatura = None


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


# --------------------------------------------------------------------------- #
#  SOZLAMALAR
# --------------------------------------------------------------------------- #
FEEDS_FILE = os.environ.get("FEEDS_FILE", "feeds.txt")
OUTPUT_FILE = os.environ.get("OUTPUT_FILE", "docs/feed.xml")  # GitHub Pages "docs/" papkasidan xizmat qiladi
MAX_ITEMS_IN_OUTPUT = 200      # yakuniy feedda saqlanadigan maksimal element soni
MIN_ITEMS_THRESHOLD = 5        # shundan kam bo'lsa, eski feed.xml SAQLANADI, yangisi yozilmaydi
MAX_ITEMS_PER_SOURCE = _env_int("MAX_ITEMS_PER_SOURCE", 10)  # har bir manbadan olinadigan maksimal element
REQUEST_TIMEOUT = 15           # sekund, har bir so'rov uchun
MAX_WORKERS = 10               # parallel so'rovlar soni
MAX_AGE_DAYS = 7               # shundan eski xabarlar feedga kiritilmaydi

FULLTEXT_ENABLED = _env_int("FULLTEXT_ENABLED", 1) == 1
FULLTEXT_MAX_CHARS = 4000      # maqola matni shu uzunlikda kesiladi (AI kredit sarfini cheklaydi)
FULLTEXT_MIN_CHARS = 300       # undan qisqa chiqqan matn "muvaffaqiyatsiz" hisoblanadi
FEED_ALREADY_FULL_CHARS = 1200  # manba o'zi shunday uzun matn bersa, qayta yuklamaymiz
MAX_FULLTEXT_FETCHES_PER_RUN = _env_int("MAX_FULLTEXT_FETCHES_PER_RUN", 80)
FULLTEXT_RETRY_HOURS = 3       # muvaffaqiyatsiz bo'lgan YANGI xabar shu soat ichida qayta uriniladi

SIMILAR_TITLE_JACCARD = 0.6    # sarlavhalar shunchalik o'xshash bo'lsa — bitta voqea (dublikat)
SIMILAR_TITLE_WINDOW_H = 72    # dublikat izlash oynasi (soat)

# "Qattiq" manbalar: umumiy mavzudagi saytlar. Ulardan faqat QUYIDAGI kalit so'zlardan
# kamida bittasi bor xabarlar olinadi. Boshqa manbalar (mudofaa, kiber) — faqat QORA RO'YXAT bilan.
STRICT_DOMAINS = {
    "technologyreview.com",
    "venturebeat.com",
    "govtech.com",
    "openai.com",
    "reliefweb.int",
    "spectrum.ieee.org",
}

# Kerakli mavzu kalit so'zlari (inglizcha va ruscha). FAQAT "qattiq" manbalarga qo'llanadi.
# Atayin "AI", "government", "policy" kabi juda umumiy so'zlar YO'Q: ular aloqasiz xabarlarni ham o'tkazib yuboradi.
POSITIVE_RE = re.compile(
    r"military|defen[cs]e|army|navy|naval|air force|marine|pentagon|nato\b|warfare|\bwar\b|missile|"
    r"drone|\buav|unmanned|weapon|munition|ammunition|troop|soldier|combat|battle|ceasefire|"
    r"sanction|treaty|diplomat|embassy|geopolit|national security|security|intelligence|"
    r"espionage|\bspy|spies|\bcia\b|\bfbi\b|\bnsa\b|terror|extremis|cyber|hack|malware|ransomware|"
    r"breach|vulnerab|exploit|zero-day|phishing|botnet|ddos|encrypt|surveillance|deepfake|"
    r"disinformation|propaganda|autonomous|semiconductor|\bchips?\b|export control|nuclear|"
    r"ukrain|russia|china|chinese|taiwan|\biran|israel|gaza|hamas|hezbollah|north korea|pakistan|"
    r"afghan|syria|yemen|houthi|kremlin|putin|"
    r"оборон|военн|арми|флот|кибер|хакер|разведк|ракет|беспилот|дрон|безопасност|нато|санкци|"
    r"дипломат|посольств|переговор|оружи|спецслужб|терро|ядерн|стратегическ",
    re.IGNORECASE,
)

# ReliefWeb — gumanitar hisobotlar (toshqin, zilzila, DREF...): bizning mavzuga aloqasiz
HUMANITARIAN_RE = re.compile(
    r"\bDREF\b|flood|earthquake|typhoon|cyclone|drought|food security|cholera|measles|epidemic|famine|"
    r"situation report|fast facts|early action|world aids day|appeal|operation update",
    re.IGNORECASE,
)

# Qora ro'yxat: sarlavha yoki havolada shu narsalar bo'lsa, xabar olinmaydi
BLOCK_TITLE_RE = re.compile(
    r"money minute|stormcast|podcast|webinar|sponsored|newsletter|giveaway|sweepstakes|"
    r"\bcredit card\b|mortgage|horoscope|recipe|fantasy football|\bnfl\b|\bnba\b|\bmlb\b",
    re.IGNORECASE,
)
BLOCK_URL_RE = re.compile(r"c4isrnet\.com/videos/|/podcast|/webinar|/sponsored|/newsletter", re.IGNORECASE)

# Matndan olib tashlanadigan ortiqcha yozuvlar
BOILERPLATE_RES = [
    re.compile(r"The post .{1,300}? appeared first on .{1,200}?(?:\.|$)", re.S),
    re.compile(r"\[?(?:…|\.\.\.)\]?\s*(?:Read more|Continue reading).*$", re.S | re.I),
    re.compile(r"\b(?:Continue reading|Read more|Read the full (?:story|article))\b\s*(?:»|›|→|…)?\s*$", re.I),
]

TITLE_STOPWORDS = {
    "the", "a", "an", "of", "to", "in", "on", "for", "and", "or", "at", "by", "with", "from",
    "as", "is", "are", "was", "be", "its", "it", "after", "over", "new", "says", "say", "us",
}

TRACKING_PARAMS = {"fbclid", "gclid", "mc_cid", "mc_eid", "ref", "ref_src", "cmpid", "smid"}


# --------------------------------------------------------------------------- #
#  Matn tozalash yordamchilari
# --------------------------------------------------------------------------- #
class _TextExtractor(HTMLParser):
    """HTML'dan oddiy matn ajratadi (abzatslar saqlanadi)."""

    BLOCK = {"p", "br", "div", "li", "ul", "ol", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self._skip += 1
        elif tag in self.BLOCK:
            self.parts.append("\n\n" if tag != "br" else "\n")

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self._skip:
            self._skip -= 1
        elif tag in self.BLOCK and tag != "br":
            self.parts.append("\n\n")

    def handle_data(self, data):
        if not self._skip:
            self.parts.append(data)


def strip_html(text: str) -> str:
    if not text:
        return ""
    if "<" not in text and "&" not in text:
        return text
    parser = _TextExtractor()
    try:
        parser.feed(text)
        parser.close()
    except Exception:
        return re.sub(r"<[^>]+>", " ", text)
    return "".join(parser.parts)


def clean_text(text: str) -> str:
    """HTML, ortiqcha yozuvlar, ruxsat etilmagan belgilar va bo'shliqlarni tozalaydi."""
    text = strip_html(text or "")
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    text = text.replace("\xa0", " ")
    for rx in BOILERPLATE_RES:
        text = rx.sub("", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def truncate_text(text: str, limit: int) -> str:
    """Matnni limitga kesadi, imkon qadar abzats yoki gap oxirida."""
    if len(text) <= limit:
        return text
    cut = text[:limit]
    floor = int(limit * 0.6)
    for sep in ("\n\n", ". ", "! ", "? "):
        pos = cut.rfind(sep)
        if pos >= floor:
            return cut[: pos + (0 if sep == "\n\n" else 1)].rstrip()
    return cut.rstrip()


def clean_xml_bytes(raw: bytes) -> bytes:
    """
    Ba'zi serverlar XML ichida ruxsat etilmagan control character'larni
    (invalid token xatosiga sabab bo'ladigan) qaytaradi. Ularni olib tashlaymiz.
    """
    try:
        text = raw.decode("utf-8", errors="ignore")
    except Exception:
        text = raw.decode("latin-1", errors="ignore")
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", "", text)
    return text.encode("utf-8")


# --------------------------------------------------------------------------- #
#  URL, sarlavha va dublikat yordamchilari
# --------------------------------------------------------------------------- #
def canonical_url(url: str) -> str:
    """Kuzatuv parametrlari (utm_*, fbclid) va oxirgi '/' siz, solishtirish uchun URL."""
    try:
        parts = urlsplit(url.strip())
        query = [
            (k, v)
            for k, v in parse_qsl(parts.query, keep_blank_values=True)
            if not k.lower().startswith("utm_") and k.lower() not in TRACKING_PARAMS
        ]
        host = parts.netloc.lower()
        if host.startswith("www."):
            host = host[4:]
        path = parts.path.rstrip("/") or "/"
        return urlunsplit((parts.scheme.lower(), host, path, urlencode(query), ""))
    except Exception:
        return url.strip()


def domain_of(url: str) -> str:
    try:
        host = urlsplit(url).netloc.lower()
    except Exception:
        return ""
    return host[4:] if host.startswith("www.") else host


def title_tokens(title: str) -> frozenset:
    title = re.split(r"\s[|–—-]\s", title)[0]  # " | Headlines", " - SANS ISC" kabi dumlarni kesamiz
    words = re.findall(r"[a-zа-яё0-9]+", title.lower())
    return frozenset(w for w in words if len(w) > 2 and w not in TITLE_STOPWORDS)


def similar_titles(a: frozenset, b: frozenset) -> bool:
    if len(a) < 4 or len(b) < 4:
        return False
    inter = len(a & b)
    if inter < 4:
        return False
    jaccard = inter / len(a | b)
    contain = inter / min(len(a), len(b))
    return jaccard >= SIMILAR_TITLE_JACCARD or contain >= 0.85


def get_entry_id(link: str) -> str:
    return hashlib.md5(link.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
#  Manbalarni yuklash
# --------------------------------------------------------------------------- #
def load_feed_urls(path: str) -> list[str]:
    """feeds.txt dan URL'larni o'qiydi, izoh (#) va bo'sh qatorlarni tashlab ketadi."""
    urls = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#"):
                urls.append(line)
    return urls


def fetch_single_feed(url: str):
    """
    Bitta RSS manbani o'qiydi. Xato bo'lsa, bo'sh ro'yxat va xato matnini qaytaradi.
    Xom ma'lumotni 'requests' bilan o'zimiz yuklab, tozalab, feedparser'ga beramiz.
    """
    try:
        response = requests.get(
            url,
            headers={"User-Agent": "Mozilla/5.0 (compatible; NewsAggregator/1.0)"},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        parsed = feedparser.parse(clean_xml_bytes(response.content))

        if parsed.bozo and not parsed.entries:
            return url, [], f"Parse xatosi: {parsed.bozo_exception}"

        entries = parsed.entries[:MAX_ITEMS_PER_SOURCE]
        source_name = parsed.feed.get("title", url)
        for e in entries:
            e["_source_name"] = source_name
            e["_source_url"] = url
        return url, entries, None

    except requests.exceptions.RequestException as exc:
        return url, [], f"So'rov xatosi: {exc}"
    except Exception as exc:
        return url, [], str(exc)


# --------------------------------------------------------------------------- #
#  Kesh (oldingi feed.xml) — to'liq matnni qayta yuklamaslik uchun
# --------------------------------------------------------------------------- #
def load_cache(path: str) -> dict:
    cache = {}
    if not os.path.exists(path):
        return cache
    try:
        with open(path, "rb") as f:
            parsed = feedparser.parse(f.read())
    except Exception as exc:
        print(f"  [OGOHLANTIRISH] Eski feed.xml o'qilmadi (kesh bo'sh): {exc}")
        return cache
    for e in parsed.entries:
        link = (e.get("link") or e.get("id") or "").strip()
        if not link:
            continue
        tags = {t.get("term", "") for t in e.get("tags", [])}
        st = e.get("published_parsed") or e.get("updated_parsed")
        cache[canonical_url(link)] = {
            "id": link,
            "ts": calendar.timegm(st) if st else None,
            "description": e.get("summary") or e.get("description") or "",
            "ft": "ok" if "ft:ok" in tags else ("fail" if "ft:fail" in tags else None),
        }
    return cache


# --------------------------------------------------------------------------- #
#  Xabarni normallashtirish va saralash
# --------------------------------------------------------------------------- #
def normalize_entry(raw, cache: dict, now_ts: float):
    link = (raw.get("link") or "").strip()
    title = clean_text(html.unescape(raw.get("title") or "")).replace("\n", " ").strip()
    if not link or not title:
        return None

    canon = canonical_url(link)
    cached = cache.get(canon)

    st = raw.get("published_parsed") or raw.get("updated_parsed")
    if st:
        ts = float(calendar.timegm(st))  # UTC; kompyuter vaqt mintaqasiga bog'liq emas
    elif cached and cached["ts"]:
        ts = float(cached["ts"])
    else:
        ts = now_ts
    ts = min(ts, now_ts)  # kelajak sanasi bo'lmasin

    summary = clean_text(raw.get("summary") or raw.get("description") or "")
    content_candidates = [clean_text(c.get("value", "")) for c in raw.get("content", []) or []]
    content = max(content_candidates, key=len) if content_candidates else ""

    return {
        "link": link,
        "canon": canon,
        "domain": domain_of(link),
        "title": title,
        "tokens": title_tokens(title),
        "summary": summary,
        "content": content,
        "ts": ts,
        "source_name": raw.get("_source_name", "Unknown"),
        "source_url": raw.get("_source_url", ""),
        "cached": cached,
    }


def is_relevant(item: dict) -> bool:
    if BLOCK_TITLE_RE.search(item["title"]) or BLOCK_URL_RE.search(item["link"]):
        return False
    if item["domain"] == "reliefweb.int" and HUMANITARIAN_RE.search(item["title"]):
        return False
    if item["domain"] in STRICT_DOMAINS or any(item["domain"].endswith("." + d) for d in STRICT_DOMAINS):
        probe = item["title"] + " " + item["summary"][:250]
        return bool(POSITIVE_RE.search(probe))
    return True


def text_len(item: dict) -> int:
    return max(len(item["summary"]), len(item["content"]))


def deduplicate(items: list[dict]) -> tuple[list[dict], int, int]:
    """Avval link bo'yicha, keyin sarlavha ma'nosi bo'yicha dublikatlarni olib tashlaydi."""
    # 1) link bo'yicha
    by_link: dict[str, dict] = {}
    link_dups = 0
    for it in items:
        old = by_link.get(it["canon"])
        if old is None:
            by_link[it["canon"]] = it
        else:
            link_dups += 1
            if text_len(it) > text_len(old):
                by_link[it["canon"]] = it
    unique = sorted(by_link.values(), key=lambda x: x["ts"], reverse=True)

    # 2) sarlavha ma'nosi bo'yicha (oxirgi SIMILAR_TITLE_WINDOW_H soat ichida)
    kept: list[dict] = []
    title_dups = 0
    window = SIMILAR_TITLE_WINDOW_H * 3600
    for it in unique:
        twin = None
        for k in kept:
            if abs(k["ts"] - it["ts"]) > window:
                continue
            if k["domain"] == it["domain"] and k["canon"] != it["canon"]:
                # bir sayt ichida o'xshash sarlavha — turli maqolalar bo'lishi mumkin, qattiqroq tekshiramiz
                if k["tokens"] != it["tokens"]:
                    continue
            if similar_titles(k["tokens"], it["tokens"]):
                twin = k
                break
        if twin is None:
            kept.append(it)
            continue
        title_dups += 1
        # Oldin feedda bo'lgan xabar barqaror qoladi (Make uni qayta yubormasligi uchun);
        # aks holda matni uzunroq xabar qoladi.
        new_better = (it["cached"] is not None, text_len(it)) > (twin["cached"] is not None, text_len(twin))
        if new_better:
            kept[kept.index(twin)] = it
    kept.sort(key=lambda x: x["ts"], reverse=True)
    return kept, link_dups, title_dups


# --------------------------------------------------------------------------- #
#  To'liq matnni yuklash
# --------------------------------------------------------------------------- #
def fetch_fulltext(url: str):
    """Maqola sahifasini yuklab, asosiy matnni ajratadi. Muvaffaqiyatsiz bo'lsa None."""
    if trafilatura is None:
        return None
    try:
        resp = requests.get(
            url,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
                ),
                "Accept": "text/html,application/xhtml+xml",
                "Accept-Language": "en-US,en;q=0.9,ru;q=0.8",
            },
            timeout=REQUEST_TIMEOUT,
        )
        resp.raise_for_status()
        ctype = resp.headers.get("Content-Type", "").lower()
        if "html" not in ctype and "xml" not in ctype:
            return None
        if len(resp.content) > 3_000_000:
            return None
        extracted = trafilatura.extract(
            resp.content,  # bayt ko'rinishida beramiz: kodirovkani (UTF-8, cp1251...) trafilatura o'zi aniqlaydi
            url=url,
            include_comments=False,
            include_tables=False,
            favor_precision=True,
        )
        if not extracted:
            return None
        text = clean_text(extracted)
        return text if len(text) >= FULLTEXT_MIN_CHARS else None
    except Exception:
        return None


def drop_title_line(text: str, title: str) -> str:
    """Maqola matni birinchi qatorda sarlavhani takrorlasa, uni olib tashlaydi."""
    head, _, rest = text.partition("\n")
    h = re.sub(r"\s+", " ", head).strip().lower()
    t = re.split(r"\s[|\u2013\u2014-]\s", title)[0].strip().lower()
    if rest and h and t and (h == t or (h in t and len(h) > 15) or (t in h and len(h) < len(t) + 30)):
        return rest.lstrip()
    return text


def resolve_descriptions(items: list[dict], now_ts: float) -> dict:
    """Har bir xabar uchun yakuniy 'description' va belgi (ft:ok / ft:fail / None) ni aniqlaydi."""
    stats = {"cache": 0, "feed_full": 0, "fetched_ok": 0, "fetched_fail": 0, "skipped": 0, "deferred": 0}
    to_fetch = []

    for it in items:
        cached = it["cached"]
        if cached and cached["ft"] == "ok" and cached["description"]:
            it["description"], it["marker"] = cached["description"], "ft:ok"
            stats["cache"] += 1
            continue
        if len(it["content"]) >= FEED_ALREADY_FULL_CHARS or len(it["summary"]) >= FEED_ALREADY_FULL_CHARS:
            best = it["content"] if len(it["content"]) >= len(it["summary"]) else it["summary"]
            it["description"], it["marker"] = truncate_text(best, FULLTEXT_MAX_CHARS), "ft:ok"
            stats["feed_full"] += 1
            continue

        it["description"] = truncate_text(it["summary"] or it["content"], FULLTEXT_MAX_CHARS)
        it["marker"] = None
        age_h = (now_ts - it["ts"]) / 3600
        if cached and cached["ft"] == "fail":
            it["marker"] = "ft:fail"
            if age_h > FULLTEXT_RETRY_HOURS:
                stats["skipped"] += 1
                continue
        if not FULLTEXT_ENABLED or trafilatura is None:
            continue
        to_fetch.append(it)

    # Eng yangilaridan boshlab, cheklangan sonda yuklaymiz
    to_fetch.sort(key=lambda x: x["ts"], reverse=True)
    batch, rest = to_fetch[:MAX_FULLTEXT_FETCHES_PER_RUN], to_fetch[MAX_FULLTEXT_FETCHES_PER_RUN:]
    stats["deferred"] = len(rest)

    if batch:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = {executor.submit(fetch_fulltext, it["link"]): it for it in batch}
            for future in as_completed(futures):
                it = futures[future]
                text = future.result()
                if text:
                    text = drop_title_line(text, it["title"])
                if text and len(text) > len(it["description"]) + 80:
                    it["description"], it["marker"] = truncate_text(text, FULLTEXT_MAX_CHARS), "ft:ok"
                    stats["fetched_ok"] += 1
                else:
                    it["marker"] = "ft:fail"
                    stats["fetched_fail"] += 1
    return stats


# --------------------------------------------------------------------------- #
#  Asosiy qism
# --------------------------------------------------------------------------- #
def main():
    now_ts = time.time()
    urls = load_feed_urls(FEEDS_FILE)
    print(f"Jami manbalar soni: {len(urls)}")

    cache = load_cache(OUTPUT_FILE)
    print(f"Keshdagi (oldingi feed.xml) xabarlar: {len(cache)}")

    raw_entries = []
    errors = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(fetch_single_feed, u): u for u in urls}
        for future in as_completed(futures):
            url, entries, error = future.result()
            if error:
                errors.append((url, error))
                print(f"  [XATO] {url} -> {error}")
            else:
                raw_entries.extend(entries)
                print(f"  [OK]   {url} -> {len(entries)} ta element")

    # Normallashtirish, yoshi va mavzu bo'yicha saralash
    max_age = MAX_AGE_DAYS * 86400
    items, too_old, irrelevant = [], 0, 0
    for raw in raw_entries:
        it = normalize_entry(raw, cache, now_ts)
        if it is None:
            continue
        if now_ts - it["ts"] > max_age:
            too_old += 1
            continue
        if not is_relevant(it):
            irrelevant += 1
            continue
        items.append(it)

    items, link_dups, title_dups = deduplicate(items)
    items = items[:MAX_ITEMS_IN_OUTPUT]

    print(
        f"\nJami yig'ilgan: {len(raw_entries)} | eski: {too_old} | mavzuga aloqasiz: {irrelevant} | "
        f"link dublikat: {link_dups} | ma'no dublikat: {title_dups} | qoldi: {len(items)}"
    )
    print(f"Muvaffaqiyatsiz manbalar: {len(errors)} / {len(urls)}")

    # HIMOYA QATLAMI: natija juda kam bo'lsa, eski feed.xml'ni buzmaymiz.
    if len(items) < MIN_ITEMS_THRESHOLD:
        print(
            f"\n❌ OGOHLANTIRISH: faqat {len(items)} ta element topildi (chegara: {MIN_ITEMS_THRESHOLD}). "
            f"Eski {OUTPUT_FILE} O'ZGARTIRILMAYDI — xavfsizlik uchun saqlanib qoladi."
        )
        print("Iltimos, tarmoq holati yoki manbalar ro'yxatini tekshiring.")
        sys.exit(1)

    stats = resolve_descriptions(items, now_ts)
    print(
        "To'liq matn: keshdan {cache}, manbaning o'zidan {feed_full}, yangi yuklandi {fetched_ok}, "
        "yuklab bo'lmadi {fetched_fail}, qayta urinilmadi {skipped}, navbatda {deferred}".format(**stats)
    )

    # Yakuniy feed.xml yaratish
    fg = FeedGenerator()
    fg.title("Combined Security & Geopolitics Feed")
    fg.link(href="https://github.com/", rel="alternate")
    fg.description("50+ manbadan avtomatik yig'ilgan xavfsizlik, mudofaa, geosiyosat va kiberxavfsizlik yangiliklari")
    fg.language("en")
    fg.lastBuildDate(datetime.now(timezone.utc))

    for it in items:  # items allaqachon eng yangisidan eskisiga tartiblangan
        fe = fg.add_entry(order="append")  # 'append' — tartib o'zgarmaydi (eng yangi tepada)
        fe.id(it["link"])  # ID avvalgidek link — Make'da eski xabarlar qayta yuborilmaydi
        fe.title(it["title"])
        fe.link(href=it["link"])
        fe.description(it["description"])
        if it["source_url"]:
            fe.source(url=it["source_url"], title=it["source_name"])
        if it["marker"]:
            fe.category(term=it["marker"])
        fe.pubDate(datetime.fromtimestamp(it["ts"], tz=timezone.utc))

    os.makedirs(os.path.dirname(OUTPUT_FILE) or ".", exist_ok=True)
    fg.rss_file(OUTPUT_FILE, pretty=True)
    print(f"\n✅ Yakuniy feed saqlandi: {OUTPUT_FILE}")

    if len(errors) == len(urls):
        print("❌ Barcha manbalar muvaffaqiyatsiz tugadi!")
        sys.exit(1)


if __name__ == "__main__":
    main()
