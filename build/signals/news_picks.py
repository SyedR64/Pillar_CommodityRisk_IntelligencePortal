"""News chosen by hand: each article or its own feed summary was read first. Run to rewrite news_picks.json; add a line per new item."""
import json
from pathlib import Path
PR, LMA, WCP, DCN, SMU = 'PR Newswire', 'Light Metal Age', 'World Coffee Portal', 'Daily Coffee News', 'Steel Market Update'
N = [
 ('Friedman Industries', 'United States', 'Longview', 'Texas', '2026-12-17', 'Steel', 'Bought Behrens Metalware, which makes galvanized and coated steel containers', PR, 'https://www.prnewswire.com/news-releases/bgl-announces-the-acquisition-of-behrens-metalware-by-friedman-industries-302970804.html'),
 ('LibertyStream Infrastructure Partners Inc.', 'United States', '', 'Texas', '2026-12-17', 'Battery metals', 'Signed a deal to sell up to 50,500 tonnes of lithium carbonate from 2027 to 2030', PR, 'https://www.prnewswire.com/news-releases/mercuria-and-libertystream-sign-major-offtake-agreement-for-us-lithium-production-302970251.html'),
 ('Roasters Specialty Coffee House', 'United Arab Emirates', 'Dubai', '', '2026-12-17', 'Coffee', 'Is opening in Qatar, its second market abroad this year, on top of 12 UAE stores', WCP, 'https://www.worldcoffeeportal.com/news/uaes-roasters-specialty-coffee-house-to-enter-second-gcc-market/'),
 ('Pacific Steel Group', 'United States', '', 'California', '2026-12-16', 'Steel', 'Raised $425 million in bonds to finish a new steel mill in California', PR, 'https://www.prnewswire.com/news-releases/pacific-steel-group-raises-425-million-in-bond-financing-to-complete-californias-first-new-steel-mill-in-over-50-years-302969939.html'),
 ('U.S. Steel Corp.', 'United States', 'Pittsburgh', 'Pennsylvania', '2026-12-16', 'Steel', 'Approved $475 million for new equipment at its Gary, Indiana mill to make more steel for automakers', SMU, 'https://www.steelmarketupdate.com/2026/12/16/u-s-steel-invests-475m-in-gary-works-for-second-rh-degasser/'),
 ('Tradition Coffee Roasters', 'United States', 'Kailua', 'Hawaii', '2026-12-16', 'Coffee', 'Nearly tripled its roasting capacity as its wholesale business grows', DCN, 'https://dailycoffeenews.com/2026/12/16/tradition-coffee-roasters-solidified-in-hawaii-with-expanded-roastery/'),
 ("Saint Drogo's Coffee & Bake House", 'United States', '', 'New York', '2026-12-15', 'Coffee', 'Opened a second location in northern New York', DCN, 'https://dailycoffeenews.com/2026/12/15/saint-drogos-coffee-bake-house-finds-its-second-calling/'),
 ('REAZN Group S.A.', 'Luxembourg', '', '', '2026-12-15', 'Zinc', 'Developed an aluminum alloy with Novelis that swaps new zinc for recycled zinc', LMA, 'https://www.lightmetalage.com/news/industry-news/casthouse/novelis-and-reazn-advance-use-of-recycled-zinc-in-high-performance-aluminum-alloys/'),
 ('Compose Coffee', 'South Korea', '', '', '2026-12-15', 'Coffee', 'Is opening in Japan, its third new country this year, on top of 3,000 sites at home', WCP, 'https://www.worldcoffeeportal.com/news/compose-coffee-to-enter-japan-for-third-international-launch-of-2026/'),
 ('Mega Coffee', 'South Korea', 'Seoul', '', '2026-12-14', 'Coffee', 'Opened in New York, its first market outside East Asia', WCP, 'https://www.worldcoffeeportal.com/news/south-koreas-mega-coffee-sizes-up-the-us-market/'),
 ('Nemak', 'Mexico', '', '', '2026-12-10', 'Aluminum', 'Opened an aluminum parts plant in Augusta, Georgia', LMA, 'https://www.lightmetalage.com/news/industry-news/automotive/nemak-celebrates-opening-of-its-new-aluminum-manufacturing-facility-in-georgia/'),
]
K = ('company', 'country', 'city', 'region', 'date', 'commodity', 'what', 'source', 'url')
json.dump([{**dict(zip(K, r)), 'published': r[4], 'usd': None, 'kind': 'news'} for r in N], open(Path(__file__).with_name('news_picks.json'), 'w', encoding='utf-8'), ensure_ascii=False, indent=1); print(len(N))
