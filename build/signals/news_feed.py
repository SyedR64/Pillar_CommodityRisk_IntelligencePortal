"""Recent headlines that may name a buyer, from open feeds: python3 -I build/signals/news_feed.py [days]. Read the article, then add a line to news_picks.py."""
import datetime as dt, email.utils, html, re, sys, urllib.request
DAYS = int(sys.argv[1]) if len(sys.argv) > 1 else 4
PR = 'https://www.prnewswire.com/rss/'
FEEDS = [PR + 'heavy-industry-manufacturing-latest-news/heavy-industry-manufacturing-latest-news-list.rss', PR + 'heavy-industry-manufacturing-latest-news/mining-metals-list.rss', PR + 'consumer-products-retail-latest-news/food-beverages-list.rss',
         PR + 'automotive-transportation-latest-news/automotive-transportation-latest-news-list.rss', 'https://www.lightmetalage.com/feed/', 'https://dailycoffeenews.com/feed/', 'https://www.steelmarketupdate.com/feed/', 'https://www.worldcoffeeportal.com/rss', 'https://www.manufacturingdive.com/feeds/news/']
PAT = re.compile(r'alumin|copper|steel|nickel|zinc|\btin\b|metal|coffee|roast|foundry|casting|lithium|cobalt|smelter|extru|\bwire\b|cable|scrap', re.I); seen = set()
for u in FEEDS:
    try: s = urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'commodity-signals/1.0'}), timeout=25).read().decode('utf-8', 'replace')
    except Exception as e: print('NO ANSWER', u, e); continue
    for it in re.findall(r'(?s)<item[ >].*?</item>', s):
        g = lambda t: re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', re.sub(r'<!\[CDATA\[|\]\]>', '', (re.search(rf'(?s)<{t}[^>]*>(.*?)</{t}>', it) or ['', ''])[1])))).strip()
        try: d = email.utils.parsedate_to_datetime(g('pubDate')).date()
        except Exception: continue
        if (dt.date.today() - d).days <= DAYS and PAT.search(g('title')) and g('link') not in seen: seen.add(g('link')); print(f"{d} | {g('title')[:180]} | {g('description')[:300]} | {g('link')}")
