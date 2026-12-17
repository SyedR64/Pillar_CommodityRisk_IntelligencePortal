#!/bin/sh
# The morning refresh, in two steps so the new rows can be read in between. Never touches main.
#   sh build/signals/daily.sh pull      fetch every source, rebuild data/signals.json, show what is new
#   sh build/signals/daily.sh publish   check it again, commit only the feed, push os-rebuild, print the commit to deploy
cd "$(dirname "$0")/../.." || exit 1
stop() { echo "STOP: $1"; exit 1; }
[ "$(git branch --show-current)" = os-rebuild ] || stop "not on os-rebuild"
FILES="data/signals.json build/signals/drop.txt build/signals/news_picks.py build/signals/news_picks.json"
others() { other=$(git status --porcelain | cut -c4- | grep -vxF "$(echo $FILES | tr ' ' '\n')"); [ -z "$other" ] || stop "unexpected changed files: $other"; }
check() {
python3 -I - <<'E' || stop "the feed failed its checks; nothing was published"
import collections, datetime as dt, json, re, subprocess, sys
new = json.load(open('data/signals.json', encoding='utf-8'))['items']; old = json.loads(subprocess.run(['git', 'show', 'HEAD:data/signals.json'], capture_output=True, text=True).stdout)['items']
bad = []
if len(new) < len(old) * .6: bad.append(f'only {len(new)} events, was {len(old)}')
gone = {x['source'] for x in old if sum(y['source'] == x['source'] for y in old) >= 8} - {x['source'] for x in new}
if gone: bad.append(f'a whole source vanished: {gone}')
for x in new:
    if re.search(r'\S+@\S+\.\w|\(\d{3}\) ?\d{3}', json.dumps(x, ensure_ascii=False)): bad.append('contact details in ' + x['name'])
    if x['date'] > dt.date.today().isoformat(): bad.append('future date: ' + x['name'])
key = lambda x: (x['name'], x['date'], x['kind'], x['com']); had = {key(x) for x in old}; fresh = [x for x in new if key(x) not in had]
print(f"{len(new)} events, {len({x['co'] for x in new})} firms, {len(fresh)} new since the live version, newest {new[0]['date']}"); print(dict(collections.Counter(x['source'] for x in new)))
for x in fresh: print('NEW', x['date'], '|', x['name'], '|', x['country'], '|', x['com'], '|', x['what'], '|', x['url'])
for b in bad: print('PROBLEM', b)
sys.exit(bool(bad))
E
}
case "$1" in
pull)
  others   # leftovers from a half-finished morning are fine; anything else means someone is working here
  git pull -q --ff-only origin os-rebuild || stop "could not update from GitHub"
  python3 -I build/signals/news_picks.py >/dev/null && sh build/signals/refresh.sh | grep -E "KEPT OLD|events at|failed" ; check ;;
publish)
  others
  python3 -I build/signals/news_picks.py >/dev/null && python3 -I build/signals/tidy.py build/signals/raw >/dev/null && python3 -I build/merge_signals.py build/signals/raw >/dev/null || stop "the merge failed"
  check
  git diff --quiet -- $FILES && { echo "NOTHING NEW"; exit 0; }
  git add $FILES
  GIT_AUTHOR_NAME="Syed Rahman" GIT_COMMITTER_NAME="Syed Rahman" GIT_AUTHOR_EMAIL="34851382+SyedR64@users.noreply.github.com" GIT_COMMITTER_EMAIL="34851382+SyedR64@users.noreply.github.com" \
    git commit -q -m "Refresh new signals $(date +%F)" || stop "commit failed"
  git push -q origin os-rebuild || stop "push failed"
  echo "DEPLOY $(git rev-parse HEAD)" ;;
live)   # wait until the live site serves this feed
  for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30; do curl -s "https://pillar-desk.vercel.app/data/signals.json?c=$(date +%s)" | cmp -s - data/signals.json && { echo "LIVE"; curl -s https://pillar-desk.vercel.app/api/health; exit 0; }; sleep 5; done; stop "the live site does not show the new feed yet" ;;
*) echo "use: pull, publish or live"; exit 2 ;;
esac
