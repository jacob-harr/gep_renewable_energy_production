'''
NatCap TEEMs Global GEP: Renewable Energy Production (LCOE resource-rent method)
Jacob Harris

Computes country-level GEP for renewable electricity in 2019 USD:

    GEP = P x Q x lambda

where Q is IRENA generation (GWh), P is the World Bank electricity
price (converted to USD/GWh), and lambda is the resource rent share of
revenue, using IRENA levelized cost of electricity (LCOE) as the cost
of production:

    rent_t   = Q_t * (P - LCOE_t)                 for each sub-technology t
    lambda   = sum_t rent_t / (P * sum_t Q_t)
             = (P - LCOE_w) / P
    GEP      = P x Q x lambda = Q x (P - LCOE_w)

LCOE_w is the generation-weighted LCOE across a country's
sub-technologies (e.g. onshore + offshore wind; solar PV + solar
thermal). Lambda is floored at 0: where LCOE exceeds the electricity
price there is no resource rent, so GEP is 0 (not NA, because all
inputs exist). Values are in current (2019) USD; there is no PPP
conversion.

-------------------------------------------------------------------
COUNTRY -> LCOE MAPPING
-------------------------------------------------------------------
../data/IRENA_LCOE.csv (columns: country, Group Technology, Technology,
LCOE_usd_2019_per_kwh) holds country rows (e.g. Germany onshore wind),
a few regional rows (Asia and Europe offshore wind) and global rows.
Each IRENA country is matched, per sub-technology, to the first of:

    1. its own country row
    2. a regional row for its IRENA cost region or a wider region
       (e.g. Korea offshore -> Asia)
    3. the median of the listed countries in its cost region, then in
       its wider region (e.g. Kenya PV -> South Africa, the only listed
       African country). The median keeps one high-cost country (e.g.
       UK solar PV) from setting the value for its whole region.
    4. the global row
    5. the median of all rows for that sub-technology

Cost regions follow IRENA's cost-report grouping (Eurasia = Russia,
Turkey, the Caucasus and Central Asia; Mexico is in Central America and
the Caribbean; Middle East falls back to Other Asia then Asia).

Outputs
  ../output/
    {Resource}_provision_gep.csv   iso3_r250_id, iso3_r250_label,
                                   iso3_r250_name, Q, P, lambda,
                                   {Resource}_provision
    all_energy_provision_gep.csv   the three provisions side by side
                                   (missing cells blank)
  ../output/diagnostics/
    lcoe_country_mapping.csv       country x sub-technology -> LCOE used
                                   and its source
    lcoe_lambda_detail.csv         country x resource: Q, P, LCOE_w,
                                   unfloored and floored lambda, LCOE
                                   source; read by 03_results_vis.py
'''

import os
import pandas as pd
import geopandas as gpd

# --------------- configuration ---------------
data_dir = '../data'
output_dir = os.path.join('..', 'output')
diagnostics_dir = os.path.join(output_dir, 'diagnostics')
TARGET_YEAR = 2019

TECHNOLOGIES_OF_INTEREST = [
    'Solar energy',
    'Wind energy',
    'Geothermal energy',
]

# Unit conversions to USD/GWh
CENTS_PER_KWH_TO_USD_PER_GWH = 10_000       # 0.01 USD/kWh x 1e6 kWh/GWh
USD_PER_KWH_TO_USD_PER_GWH = 1_000_000

# --------------- IRENA cost-region crosswalk ---------------
SOUTH_AMERICA = {'ARG', 'BOL', 'BRA', 'CHL', 'COL', 'ECU', 'FLK', 'GUF',
                 'GUY', 'PER', 'PRY', 'SGS', 'SUR', 'URY', 'VEN'}
EURASIA = {'ARM', 'AZE', 'GEO', 'KAZ', 'KGZ', 'RUS', 'TJK', 'TKM', 'TUR',
           'UZB'}
MIDDLE_EAST = {'ARE', 'BHR', 'IRN', 'IRQ', 'ISR', 'JOR', 'KWT', 'LBN',
               'OMN', 'PSE', 'QAT', 'SAU', 'SYR', 'YEM'}
EUROPE_EXTRA = {'CYP'}   # UN Western Asia, IRENA Europe

# Wider regions to try after the cost region, in order
FALLBACK_REGIONS = {
    'Middle East': ['Other Asia', 'Asia'],
    'Other Asia': ['Asia'],
    'Eurasia': ['Asia'],
    'Europe': [],
    'Africa': [],
    'North America': ['Americas'],
    'Central America and the Caribbean': ['Americas'],
    'South America': ['Americas'],
    'Oceania': [],
}

# Labels in the LCOE file's 'country' column. Country labels map to
# ISO3; region labels are matched against cost and wider regions.
LCOE_COUNTRY_ISO3 = {
    'Australia': 'AUS', 'Belgium': 'BEL', 'Brazil': 'BRA', 'Canada': 'CAN',
    'China': 'CHN', 'Denmark': 'DNK', 'France': 'FRA', 'Germany': 'DEU',
    'India': 'IND', 'Italy': 'ITA', 'Japan': 'JPN', 'Malaysia': 'MYS',
    'Mexico': 'MEX', 'Netherlands': 'NLD', 'Republic of Korea': 'KOR',
    'South Africa': 'ZAF', 'Spain': 'ESP', 'Sweden': 'SWE',
    'Switzerland': 'CHE', 'Thailand': 'THA', 'Turkey': 'TUR',
    'United Kingdom': 'GBR', 'United States': 'USA', 'Viet Nam': 'VNM',
}
LCOE_REGION_LABELS = {'Asia', 'Europe', 'Americas', 'Africa', 'Oceania',
                      'Other Asia', 'Eurasia', 'Middle East',
                      'North America', 'South America',
                      'Central America and the Caribbean'}
LCOE_GLOBAL_LABEL = 'global'


def cost_region(iso3, un_region, un_subregion):
    """Assign an IRENA cost-report region from ISO3 and UN M49 region."""
    if iso3 in EURASIA:
        return 'Eurasia'
    if iso3 in MIDDLE_EAST:
        return 'Middle East'
    if iso3 in EUROPE_EXTRA or un_region == 'Europe':
        return 'Europe'
    if un_region == 'Africa':
        return 'Africa'
    if un_region == 'Oceania':
        return 'Oceania'
    if un_region == 'Asia':
        return 'Other Asia'
    if un_subregion == 'Northern America':
        return 'North America'
    if iso3 in SOUTH_AMERICA:
        return 'South America'
    return 'Central America and the Caribbean'


def source_category(source):
    """Collapse a detailed LCOE source into Own / Regional / Global."""
    if source == 'own country':
        return 'Own country'
    if source in ('global row', 'median of all rows'):
        return 'Global'
    return 'Regional'


# --------------- load data ---------------
irena_df = pd.read_csv(os.path.join(data_dir, 'IRENA_prod_by_country.csv'))

# World Bank electricity price: cents/kWh -> USD/GWh
price_df = pd.read_csv(os.path.join(data_dir, 'WB_price_data.csv'))
price_df = price_df.rename(columns={'Economy ISO3': 'ISO3 code', 'Price': 'P'})
price_df['P'] = price_df['P'] * CENTS_PER_KWH_TO_USD_PER_GWH
price_year = price_df[price_df['Year'] == TARGET_YEAR][['ISO3 code', 'P']]

# IRENA LCOE: USD/kWh -> USD/GWh
lcoe_df = pd.read_csv(os.path.join(data_dir, 'IRENA_LCOE.csv'))
lcoe_df['LCOE_USD_GWh'] = lcoe_df['LCOE_usd_2019_per_kwh'] * USD_PER_KWH_TO_USD_PER_GWH

# Country correspondence table
corr_gdf = gpd.read_file(os.path.join(data_dir, 'ee_r264_correspondence.gpkg'))
corr_gdf = corr_gdf[['iso3_r250_id', 'iso3_r250_label', 'iso3_r250_name']]

# --------------- map every IRENA country to an LCOE ---------------
# Fail loudly on any LCOE label the script does not recognise, so new
# rows are never silently ignored.
unknown = set(lcoe_df['country']) - set(LCOE_COUNTRY_ISO3) \
    - LCOE_REGION_LABELS - {LCOE_GLOBAL_LABEL}
if unknown:
    raise ValueError(f"Unrecognised labels in IRENA_LCOE.csv: {sorted(unknown)}. "
                     f"Add them to LCOE_COUNTRY_ISO3 or LCOE_REGION_LABELS.")

countries = (
    irena_df[['ISO3 code', 'Country', 'Region', 'Sub-region']]
    .drop_duplicates(subset='ISO3 code')
    .rename(columns={'Region': 'wide_region'})
)
countries['cost_region'] = [
    cost_region(i, r, s) for i, r, s in
    zip(countries['ISO3 code'], countries['wide_region'], countries['Sub-region'])
]
region_of = countries.set_index('ISO3 code')[['cost_region', 'wide_region']]

lcoe_df['ISO3 code'] = lcoe_df['country'].map(LCOE_COUNTRY_ISO3)
country_rows = lcoe_df.dropna(subset=['ISO3 code'])
region_rows = lcoe_df[lcoe_df['country'].isin(LCOE_REGION_LABELS)]
global_rows = lcoe_df[lcoe_df['country'] == LCOE_GLOBAL_LABEL]

own = {(r['Technology'], r['ISO3 code']): r['LCOE_USD_GWh']
       for _, r in country_rows.iterrows()}
regional = {(r['Technology'], r['country']): r['LCOE_USD_GWh']
            for _, r in region_rows.iterrows()}
glob = {r['Technology']: r['LCOE_USD_GWh'] for _, r in global_rows.iterrows()}
tech_median = lcoe_df.groupby('Technology')['LCOE_USD_GWh'].median().to_dict()

# Listed countries tagged with their regions, for regional medians
listed = country_rows.join(region_of, on='ISO3 code')


def regional_median(tech, label):
    """Median LCOE of listed countries in a cost or wider region."""
    m = listed[(listed['Technology'] == tech)
               & ((listed['cost_region'] == label)
                  | (listed['wide_region'] == label))]
    if m.empty:
        return None, None
    return m['LCOE_USD_GWh'].median(), f"median of {len(m)} listed in {label}"


def lookup(tech, iso3, regions):
    """Return (LCOE_USD_GWh, source) for one country and sub-technology."""
    if (tech, iso3) in own:
        return own[(tech, iso3)], 'own country'
    for label in regions:
        if (tech, label) in regional:
            return regional[(tech, label)], f'{label} regional row'
    for label in regions:
        val, src = regional_median(tech, label)
        if val is not None:
            return val, src
    if tech in glob:
        return glob[tech], 'global row'
    return tech_median[tech], 'median of all rows'


mapping_rows = []
for _, c in countries.iterrows():
    regions = ([c['cost_region']] + FALLBACK_REGIONS[c['cost_region']]
               + [c['wide_region']])
    regions = list(dict.fromkeys(regions))          # de-duplicate, keep order
    for tech in lcoe_df['Technology'].unique():
        lcoe, source = lookup(tech, c['ISO3 code'], regions)
        mapping_rows.append({
            'ISO3 code': c['ISO3 code'],
            'Country': c['Country'],
            'cost_region': c['cost_region'],
            'Technology': tech,
            'lcoe_source': source,
            'LCOE_USD_GWh': lcoe,
        })
mapping = pd.DataFrame(mapping_rows)

# --------------- QUANTITY ---------------
# Generation by sub-technology (needed for the weighted LCOE), summed
# across producer types.
q_sub = (
    irena_df[(irena_df['Group Technology'].isin(TECHNOLOGIES_OF_INTEREST))
             & (irena_df['Year'] == TARGET_YEAR)]
    .groupby(['ISO3 code', 'Group Technology', 'Technology'], as_index=False)
    ['Electricity Generation (GWh)'].sum()
    .rename(columns={'Electricity Generation (GWh)': 'Q'})
)

# Q at the resource (Group Technology) level for every producer
q_year = (q_sub.groupby(['ISO3 code', 'Group Technology'], as_index=False)
          ['Q'].sum())

# --------------- NATURE'S CONTRIBUTION (lambda) ---------------
# Generation-weighted LCOE per country and resource, then
# lambda = (P - LCOE_w) / P, floored at 0.
sub = q_sub.merge(mapping[['ISO3 code', 'Technology', 'LCOE_USD_GWh', 'lcoe_source']],
                  on=['ISO3 code', 'Technology'], how='inner')
sub = sub[sub['Q'] > 0].copy()
sub['Q_x_LCOE'] = sub['Q'] * sub['LCOE_USD_GWh']

# LCOE source of the sub-technology carrying the most generation
dominant = (sub.sort_values('Q', ascending=False)
            .drop_duplicates(subset=['ISO3 code', 'Group Technology'])
            [['ISO3 code', 'Group Technology', 'lcoe_source']])

lcoe_w = sub.groupby(['ISO3 code', 'Group Technology'], as_index=False).agg(
    Q_priced=('Q', 'sum'), Q_x_LCOE=('Q_x_LCOE', 'sum'))
lcoe_w['LCOE_w'] = lcoe_w['Q_x_LCOE'] / lcoe_w['Q_priced']
lcoe_w = lcoe_w.merge(dominant, on=['ISO3 code', 'Group Technology'], how='left')

# Lambda needs a price, so only priced producers get one
core = lcoe_w.merge(price_year, on='ISO3 code', how='inner')
core['lambda_raw'] = (core['P'] - core['LCOE_w']) / core['P']
core['nat_contrib'] = core['lambda_raw'].clip(lower=0)

# Report generation from sub-technologies with no LCOE in the file
no_lcoe = q_sub[~q_sub['Technology'].isin(lcoe_df['Technology']) & (q_sub['Q'] > 0)]
if not no_lcoe.empty:
    no_lcoe = no_lcoe.merge(q_year.rename(columns={'Q': 'Q_total'}),
                            on=['ISO3 code', 'Group Technology'])
    no_lcoe['share'] = no_lcoe['Q'] / no_lcoe['Q_total']
    for tech_sub, grp in no_lcoe.groupby('Technology'):
        big = grp[grp['share'] >= 0.10].sort_values('share', ascending=False)
        listed_big = ', '.join(f"{i} {v:.0%}" for i, v in
                               zip(big['ISO3 code'], big['share'])) or 'none'
        print(f"  {tech_sub}: no LCOE in file; generated in {len(grp)} countries, "
              f"whose lambda comes from their other sub-technologies. "
              f">=10% of resource output in: {listed_big}")

for tech in TECHNOLOGIES_OF_INTEREST:
    t = core[core['Group Technology'] == tech]
    if t.empty:
        print(f"  {tech}: no LCOE rows in IRENA_LCOE.csv "
              f"-> lambda and provision are NA")
    else:
        n_zero = int((t['lambda_raw'] <= 0).sum())
        print(f"  {tech}: lambda for {len(t)} countries; "
              f"{n_zero} have LCOE >= price (lambda floored at 0)")

# --------------- SAVE RESULTS ---------------

def save_gep_by_technology(output_path='.'):
    """
    For each resource, write a CSV with columns:
        iso3_r250_id, iso3_r250_label, iso3_r250_name,
        Q, P, lambda, <Resource>_provision

    Every country in the correspondence table appears. Q, P and lambda
    are joined independently, so each shows a value where available and
    NA where not. The provision (2019 USD) is Q * P * lambda, which is
    NA whenever ANY input is missing -- never 0 -- because NA propagates
    through the arithmetic. A provision of 0 means all inputs exist but
    LCOE >= price (no resource rent). Rows are sorted by iso3_r250_id.

    Also writes all_energy_provision_gep.csv: the three resource
    provision columns side by side, with missing values left blank.
    """
    os.makedirs(output_path, exist_ok=True)

    # Correspondence: drop the stray all-NA row, then collapse rows that
    # share BOTH id and label so one country value is not double-counted.
    # Distinct labels that map to the same iso3_r250_id are kept and
    # their Q/P/lambda are summed together in the groupby below.
    corr = (corr_gdf
            .dropna(subset=['iso3_r250_id'])
            .drop_duplicates(subset=['iso3_r250_id', 'iso3_r250_label'],
                             keep='first'))
    key_cols = ['iso3_r250_id', 'iso3_r250_label', 'iso3_r250_name']
    combined = None

    def _sum_na(series):
        # Sum, but keep an all-missing group as NA (not 0)
        return series.sum(min_count=1)

    for tech in TECHNOLOGIES_OF_INTEREST:
        sanitized = str(tech).replace(' ', '_').replace('/', '_')
        prov_col = f'{sanitized}_provision'

        merged = corr.copy()
        qd = q_year[q_year['Group Technology'] == tech][['ISO3 code', 'Q']]
        ld = (core[core['Group Technology'] == tech]
              [['ISO3 code', 'nat_contrib']]
              .rename(columns={'nat_contrib': 'lambda'}))
        for df_ in (qd, price_year, ld):
            merged = merged.merge(df_, left_on='iso3_r250_label',
                                  right_on='ISO3 code',
                                  how='left').drop(columns='ISO3 code')

        # One row per iso3_r250_id; distinct labels sharing an id are summed
        final_df = (
            merged.groupby('iso3_r250_id', as_index=False)
            .agg(iso3_r250_label=('iso3_r250_label', 'first'),
                 iso3_r250_name=('iso3_r250_name', 'first'),
                 Q=('Q', _sum_na), P=('P', _sum_na),
                 lam=('lambda', _sum_na))
            .rename(columns={'lam': 'lambda'})
        )

        # GEP provision in 2019 USD; NA propagates when any input is missing
        final_df[prov_col] = final_df['Q'] * final_df['P'] * final_df['lambda']

        final_df['Q'] = final_df['Q'].round(2)
        final_df['P'] = final_df['P'].round(2)
        final_df['lambda'] = final_df['lambda'].round(2)
        final_df[prov_col] = final_df[prov_col].round(0)

        final_df = final_df[key_cols + ['Q', 'P', 'lambda', prov_col]
                            ].sort_values('iso3_r250_id')

        filepath = os.path.join(output_path, f'{sanitized}_provision_gep.csv')
        final_df.to_csv(filepath, index=False, na_rep='NA')
        n_na = int(final_df[prov_col].isna().sum())
        n_zero = int((final_df[prov_col] == 0).sum())
        print(f"Saved: {filepath} ({len(final_df)} rows, {n_na} NA, "
              f"{n_zero} zero-rent provisions)")

        prov_slice = final_df[key_cols + [prov_col]]
        combined = (prov_slice if combined is None
                    else combined.merge(prov_slice, on=key_cols, how='outer'))

    # Combined file: missing cells left blank (default na_rep='')
    combined = combined.sort_values('iso3_r250_id')
    combined_path = os.path.join(output_path, 'all_energy_provision_gep.csv')
    combined.to_csv(combined_path, index=False)
    print(f"Saved: {combined_path} ({len(combined)} rows)")


def save_lcoe_diagnostics(diag_path):
    """Write the LCOE mapping and per-country lambda detail used by 03."""
    os.makedirs(diag_path, exist_ok=True)

    mapping_path = os.path.join(diag_path, 'lcoe_country_mapping.csv')
    mapping.sort_values(['Technology', 'ISO3 code']).to_csv(
        mapping_path, index=False)
    print(f"Saved: {mapping_path} ({len(mapping)} rows)")

    # Every producer of each resource, with lambda where P and LCOE exist
    names = countries[['ISO3 code', 'Country', 'cost_region']]
    # (producers without a price keep their LCOE for reference; P and
    # lambda are blank for them)
    keys = ['ISO3 code', 'Group Technology']
    detail = (q_year.merge(names, on='ISO3 code', how='left')
              .merge(price_year, on='ISO3 code', how='left')
              .merge(lcoe_w[keys + ['LCOE_w', 'lcoe_source']], on=keys, how='left')
              .merge(core[keys + ['lambda_raw', 'nat_contrib']], on=keys, how='left')
              .rename(columns={'nat_contrib': 'lambda'}))
    detail['lcoe_category'] = detail['lcoe_source'].map(
        lambda s: source_category(s) if isinstance(s, str) else pd.NA)
    detail = detail[['Country', 'ISO3 code', 'cost_region', 'Group Technology',
                     'Q', 'P', 'LCOE_w', 'lambda_raw', 'lambda',
                     'lcoe_source', 'lcoe_category']]
    detail_path = os.path.join(diag_path, 'lcoe_lambda_detail.csv')
    detail.sort_values(['Group Technology', 'Country']).to_csv(
        detail_path, index=False)
    print(f"Saved: {detail_path} ({len(detail)} rows)")


save_gep_by_technology(output_path=output_dir)
save_lcoe_diagnostics(diagnostics_dir)
