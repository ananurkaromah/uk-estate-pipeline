# Snapshot: 2026-12-07

Frozen record. Do not edit except to fix typos; corrections go in the Notes section.

- Data through: 2026-10-30
- Warehouse state: monthly update after the 2026-11-04 snapshot

## Key figures

| Metric | Value |
|---|---|
| Total transactions | 5,363,676 |
| Latest transaction date | 2026-10-30 |
| Median sale price (Category A, non-outlier, all loaded data) | £288,950 |
| Geographic match rate | 100% (rounded to one decimal) |
| Price outliers flagged (> £10M) | 6,076 |

## Key findings

**Data scale and quality:** The Gold layer holds 5,363,676 transactions (dated up to October 2026), 91,741 more than the previous snapshot, with a geographic match rate of 100% (rounded to one decimal). The national median sale price for standard (Category A), non-outlier transactions is £288,950. A total of 6,076 entries priced above £10M (about 0.11% of rows) are flagged as potential data-entry errors or bulk sales, preserved for audit traceability, and excluded from price charts.

**Regional price differences:** London is far above every other region (monthly average typically £650K-£750K), followed by the South East (around £450K), while the North East is lowest (around £200K). London also has the most flat-heavy mix, with about 53% of its standard transactions being flats, whereas detached homes are most prominent in the East Midlands (roughly 39% of its standard transactions). Pooled across 2021-2025 (so not current price levels), the median detached home in London is about £900K, against roughly £590K in the South East and about £290K in the North East, and flats are the lowest-priced type in most regions (about £450K in London). The South East (about 137K) and the North West (about 106K) recorded the most standard transactions in 2025; these are raw counts, not adjusted for housing stock or population, so they say little about relative market strength. Average prices moved modestly over 2021-2025 in most regions, with a simultaneous dip across regions in mid-2021 and a sharp one-month swing in London in spring 2025; the causes were not investigated.

**Growth districts:** Ranked by compound annual growth rate (CAGR) in average price within the full calendar years 2021-2025, W1W (Central London) leads at about 16% per year, followed by EX35 at about 16% and W1U (Central London) at roughly 14.7%, while the remaining seven districts in the top ten (BD1, L26, OL8, IP15, L28, TN36, DH9) fall between roughly 8.7% and 10.8%. Each district-year in the ranking has at least 30 Category A sales, but a few high-value sales or a shift in property mix can still move the ranking, especially in smaller districts. Regional year-over-year changes in average price for 2022-2025 stay roughly between -1.5% and +7%, so district CAGRs of roughly 9-16% per year are several times higher than the regional movements and likely reflect mix shifts and individual high-value sales rather than typical market growth. The ranking measures historical appreciation within the loaded data window, not a market forecast.

## Screenshots

### Overview and data quality
![Overview and data quality](01-overview-data-quality.png)

### Monthly average price trend
![Monthly average price trend](02-monthly-price-trend.png)

### Year-over-year price growth
![Year-over-year price growth](03-yoy-price-growth.png)

### Top 10 districts by CAGR
![Top 10 districts by CAGR](04-top-10-districts-cagr.png)

### Median price by property type
![Median price by property type](05-median-price-by-property-type.png)

### Transaction volume by region (2025)
![Transaction volume by region](06-transaction-volume.png)

### Property type mix
![Property type mix](07-property-type-mix.png)

## Changes since the previous snapshot (2026-11-04)

- **Data:** the latest transaction date moved from 2026-09-30 to 2026-10-30, and total transactions rose by 91,741 (from 5,271,935 to 5,363,676). The median moved from £288,000 to £288,950, and flagged price outliers rose by 97 (from 5,979 to 6,076).
- **Charts:** all charts use the explicit 2021-2025 window, so the new 2026 data only affects the overview figures. The charts show the same picture as the previous snapshot (same top-ten CAGR districts, same regional ordering); small differences, such as the North West 2025 volume (about 106K, previously about 105K) and the W1U CAGR (about 14.7%, previously about 14.5%), come from reading values off the charts and not from new data.
- **Method:** no change.

## Notes

- 2026 data is partial: it comes only from the monthly update files since the pipeline started running, so 2026 is excluded from year-based comparisons.
