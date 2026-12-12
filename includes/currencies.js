// Currencies the pipeline loads; each rate is SEK per 1 unit of the currency.
//
// Must match DEFAULT_SERIES in fx/riksbank.py. The two lists can't drift apart silently:
//   - a currency loaded by Python but missing here  -> assert_known_currencies fails
//   - a currency listed here but not loaded         -> assert_complete_days fails
const CURRENCIES = [
  { code: "EUR", name: "Euro", seriesId: "SEKEURPMI" },
  { code: "USD", name: "US dollar", seriesId: "SEKUSDPMI" },
  { code: "GBP", name: "Pound sterling", seriesId: "SEKGBPPMI" },
  { code: "NOK", name: "Norwegian krone", seriesId: "SEKNOKPMI" },
  { code: "DKK", name: "Danish krone", seriesId: "SEKDKKPMI" },
  { code: "CHF", name: "Swiss franc", seriesId: "SEKCHFPMI" },
  { code: "JPY", name: "Japanese yen", seriesId: "SEKJPYPMI" },
  { code: "CNY", name: "Chinese yuan renminbi", seriesId: "SEKCNYPMI" },
  { code: "PLN", name: "Polish zloty", seriesId: "SEKPLNPMI" },
  { code: "CAD", name: "Canadian dollar", seriesId: "SEKCADPMI" },
];

// SQL for UNNEST([...]): one STRUCT per currency.
function sqlStructs() {
  return CURRENCIES.map(
    (c) =>
      `STRUCT('${c.code}' AS currency_code, '${c.name}' AS currency_name, '${c.seriesId}' AS series_id)`
  ).join(",\n    ");
}

module.exports = { CURRENCIES, sqlStructs };
