# Pillar GTM

A concept by Syed Rahman for growing Pillar's customer base from public trade data. It is not Pillar's official website.

It answers one question each morning: which metal and coffee buyers should we call, and why today?

## What is in it

| Screen | What it does |
| --- | --- |
| Home | Counts and dated reasons to call |
| Ask | An AI chat that answers from the leads, prices, rules and events, and drafts first messages |
| Leads | 1,831 firms as a list and a map, plus a Signal lab that changes the order |
| Reasons to call | Prices that moved, rules with a date, conferences with a guest list |
| Outreach | A drafted sequence for each lead, a board, and CRM import and export |
| Sources | Every dataset, and how the idea works in 16 countries |
| Growth plan | The film and the 90-day plan |

## Where the leads come from

- **United Kingdom:** HMRC importer register, July 2025 to October 2026
- **Canada:** Canadian Importers Database, 2022 to 2024
- **United States:** FDA food importer list for coffee, and an April 2026 pull of ocean bills of lading
- **United States, in the trade:** Small Business Administration loans since October 2024, and final EPA penalty orders since 2022. These show what a firm does, not an import, so every one starts Cold.
- **Singapore:** ACRA company register. These firms are registered in the trade. Their imports are not public.

**Hot** firms are buying now and have a dated reason to call. **Warm** firms are buying now. **Cold** firms bought before, or are on a public record as being in the trade. The score only orders firms inside each group, and it is a judgement, not a measurement.

No email addresses or phone numbers are stored. Street addresses are kept for the loan and EPA firms only, and left out where one may be a home. Each lead links to searches that find the right person.

## Run it

```bash
python3 build/serve.py
```

Then open http://localhost:8791. There is no build step.

## The chat

`api/index.py` answers Ask with Claude, and `api/_gtm.py` gives it the same data and the same score as the site. It needs one secret on the server, `ANTHROPIC_API_KEY`. Without it, Ask still works by looking answers up in the site's data.

To run the site and the chat together:

```bash
uv run --no-project --python 3.12 --with-requirements requirements.txt --with uvicorn python build/serve_chat.py
```

After changing the score or the wording in `assets/store.js`, run `python tests/parity.py` and open `/tests/parity.html`. It compares every lead between the site and the chat.

## Refresh the leads

The loaders are in `build/`. Download each public file first, then run `build/build_leads.py <raw folder> <work folder> data`. For the loan and EPA firms, run `build/load_sba.py` and `build/load_epa.py` first, and `build/geocode_us.py` between two builds to place them on the map.

## Credits

Contains public sector information licensed under the Open Government Licence v3.0 and the Open Government Licence – Canada. Contains information from data.gov.sg under the Singapore Open Data Licence. Prices: World Bank. Map tiles: Esri.
