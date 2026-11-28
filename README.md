# Preschool Vacancy Map (Singapore)

Parents enter a postal code or address (or tap "Use my location") and see childcare / preschool centres nearby on a map, coloured by vacancy, with filters for distance (< 500 m, 1 km, 2 km, 5 km, further), age group (Infant → K2), start month (this month + 6 ahead) and extras (SPARK, Saturday, extended hours, transport, subsidy). The list under the map is sortable and every view can be shared as a link.

**Live site:** https://weitanjun123.github.io/ecda-vacancy-map/

## Data
- **Vacancies & centre details:** ECDA *Listing of Centres* on data.gov.sg (`d_696c994c50745b079b3684f0e90ffc53`).
- **Coordinates:** OneMap search API (SLA), looked up once per postal code and cached in `data/geocode_cache.json`.
- **Map tiles & address search:** OneMap.

## Bot
`.github/workflows/update-data.yml` runs `scripts/update_data.py` twice a day (09:17 and 18:17 SGT). It only commits when the data actually changed. To switch to the ECDA API later, replace `fetch_datastore()`.

Vacancy status is self-reported by centres to ECDA; parents should call to confirm.
