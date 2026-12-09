'''
03_results_vis.py
NatCap TEEMs Global GEP: Renewable Energy — LCOE Method Diagnostics

Pipeline stage 03. Reads the outputs of 02_run_renewable_energy_provisions.py
(LCOE resource-rent method) and writes diagnostics to ../output/diagnostics/:

  1. country_diagnostics.csv: Q, P, LCOE, lambda (unfloored and floored),
     P*Q and GEP for every producing country & resource, with the LCOE
     source used
  2. Figures:
     a. Price vs LCOE: which countries earn a resource rent (below the
        1:1 line) and where their LCOE came from
     b. Lambda distributions by resource (box + strip)
     c. Unfloored lambda, (P - LCOE)/P: how much the floor at 0 cuts off
     d. Top-20 countries: P*Q vs P*Q*lambda (lambda's scaling effect)
     e. Lambda vs share of global production (who gets penalized?)
     f. LCOE source: share of countries and of generation valued with an
        own-country, regional or global LCOE
     g. GEP outcome per country: positive, zero (LCOE >= price), or NA
        and why
     h. Zero-rent countries: revenue (P*Q) valued at 0 because LCOE >= P

and maps to ../output/maps/ (Equal Earth equal-area projection, one panel
per resource), drawn from the provision CSVs written by 02:

  map_a_gep_share_of_global.png each country's GEP as a percentage of
                                the global total for the resource
  map_b_gep_circles.png         total GEP as log-scaled proportional
                                circles, on one size scale shared by all
                                resources
  map_c_gep_per_km2.png         GEP per km2 of country area
  map_d_gep_per_mwh.png         GEP per MWh generated (= P x lambda)

Maps A, C and D are classed choropleths (quintiles of countries with
GEP > 0): A shows each country's share of global GEP, C shows GEP divided
by country area, and D shows GEP divided by generation. In map B, circle
radius grows with log10(GEP), so circles show orders of magnitude rather
than linear differences. On every map GEP = 0 is an off-white fill with
a grey outline, and NA is the light grey base map with hatching. NA
covers both countries with no
price and countries with no IRENA record for the resource (IRENA never
reports a zero, so a missing record is missing data, not confirmed zero
production). Countries smaller than SMALL_COUNTRY_KM2 that have a GEP
value are also drawn as dots so island states stay visible.

This script does NOT compute lambda; run 02 first (or use run_all.py).
'''

import os
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import matplotlib.colors as mcolors
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
import geopandas as gpd

# --------------- configuration ---------------
provision_dir = os.path.join('..', 'output')
output_dir = os.path.join(provision_dir, 'diagnostics')
os.makedirs(output_dir, exist_ok=True)

TARGET_YEAR = 2019
USD_GWH_TO_USD_KWH = 1e-6        # plots show prices and costs in USD/kWh

TECHNOLOGIES_OF_INTEREST = [
    'Solar energy',
    'Wind energy',
    'Geothermal energy',
]
TECH_SHORT = {
    'Solar energy': 'Solar',
    'Wind energy': 'Wind',
    'Geothermal energy': 'Geothermal',
}
TECH_COLORS = {
    'Solar energy': '#F2A900',
    'Wind energy': '#4A90D9',
    'Geothermal energy': '#D9534F',
}

# LCOE source categories (fixed order and colors in every figure).
# The sources are ordered from most to least specific cost estimate, so
# they use a single-hue lightness ramp (dark = own country, light =
# global) rather than unrelated hues. Greys keep the TECH_COLORS as the
# only chromatic colors in the figures.
SOURCE_ORDER = ['Own country', 'Regional', 'Global']
SOURCE_COLORS = {
    'Own country': '#252525',
    'Regional': '#737373',
    'Global': '#bdbdbd',
}
# Label text on each fill: white on the dark and mid greys, dark on light
SOURCE_TEXT = {
    'Own country': 'white',
    'Regional': 'white',
    'Global': '#252525',
}
SOURCE_EDGE = '#252525'  # outline so the light grey points read on white
INK = '#52514e'          # secondary text / reference lines
NEUTRAL = '#c3c2b7'      # "not applicable" fills

# --------------- load 02 outputs ---------------
detail_path = os.path.join(output_dir, 'lcoe_lambda_detail.csv')
if not os.path.exists(detail_path):
    raise FileNotFoundError(f"{detail_path} not found; run 02 first.")
detail = pd.read_csv(detail_path)

# Producers with a lambda (i.e. a price) drive GEP; most figures use these
df = detail.dropna(subset=['lambda']).copy()
df['pq'] = df['Q'] * df['P']
df['gep'] = df['pq'] * df['lambda']
df['P_kwh'] = df['P'] * USD_GWH_TO_USD_KWH
df['LCOE_kwh'] = df['LCOE_w'] * USD_GWH_TO_USD_KWH
df['tech_short'] = df['Group Technology'].map(TECH_SHORT)

techs = [t for t in TECHNOLOGIES_OF_INTEREST if t in df['Group Technology'].unique()]

# =====================================================================
# OUTPUT 1: CSV table
# =====================================================================
out = detail.copy()
out['pq'] = out['Q'] * out['P']
out['gep'] = out['pq'] * out['lambda']
csv_path = os.path.join(output_dir, 'country_diagnostics.csv')
out.sort_values(['Group Technology', 'Country']).to_csv(csv_path, index=False)
print(f"Saved diagnostics table: {csv_path}  ({len(out)} rows)")

print("\n" + "=" * 70)
print("SUMMARY STATISTICS BY TECHNOLOGY (countries with a price)")
print("=" * 70)
for tech in techs:
    grp = df[df['Group Technology'] == tech]
    zero = grp[grp['lambda'] == 0]
    print(f"\n--- {TECH_SHORT[tech]} ({len(grp)} countries) ---")
    print(f"  Lambda   min={grp['lambda'].min():.3f}  "
          f"median={grp['lambda'].median():.3f}  max={grp['lambda'].max():.3f}")
    print(f"  Zero rent: {len(zero)} countries, "
          f"{zero['Q'].sum() / grp['Q'].sum():.1%} of generation, "
          f"P*Q ${zero['pq'].sum() / 1e9:.2f}B valued at 0")
    print(f"  GEP total ${grp['gep'].sum() / 1e9:.2f}B of "
          f"P*Q ${grp['pq'].sum() / 1e9:.2f}B "
          f"({grp['gep'].sum() / grp['pq'].sum():.1%})")
    counts = grp['lcoe_category'].value_counts()
    print("  LCOE source: " + ', '.join(f"{c} {counts.get(c, 0)}" for c in SOURCE_ORDER))

# =====================================================================
# PLOTTING HELPERS
# =====================================================================

def save_fig(fig, name):
    path = os.path.join(output_dir, name)
    fig.savefig(path, dpi=200, bbox_inches='tight', facecolor='white')
    plt.close(fig)
    print(f"Saved: {path}")


def style_axes(ax, grid_axis='both'):
    ax.grid(axis=grid_axis, alpha=0.25)
    ax.set_axisbelow(True)
    for side in ('top', 'right'):
        ax.spines[side].set_visible(False)


def usd_kwh_formatter(x, _):
    return f'{x:g}'

# =====================================================================
# FIGURE A: Price vs LCOE (log-log), colored by LCOE source
# =====================================================================

fig, axes = plt.subplots(1, len(techs), figsize=(5.2 * len(techs), 5.2),
                         squeeze=False)
axes = axes[0]
fig.suptitle(f'Electricity Price vs LCOE — countries above the line earn no '
             f'resource rent (λ = 0) — {TARGET_YEAR}', fontsize=13, y=1.02)

lo = min(df['P_kwh'].min(), df['LCOE_kwh'].min()) * 0.8
hi = max(df['P_kwh'].max(), df['LCOE_kwh'].max()) * 1.25

for ax, tech in zip(axes, techs):
    grp = df[df['Group Technology'] == tech]
    # Zero-rent region (LCOE >= P) shaded
    # (a very light tint, so the grey points stay visible on top of it)
    ax.fill_between([lo, hi], [lo, hi], [hi, hi], color='#f3f3f3',
                    lw=0, zorder=0)
    ax.plot([lo, hi], [lo, hi], color=INK, lw=1, ls='--', zorder=1)
    for cat in SOURCE_ORDER:
        g = grp[grp['lcoe_category'] == cat]
        if g.empty:
            continue
        ax.scatter(g['P_kwh'], g['LCOE_kwh'], s=34, color=SOURCE_COLORS[cat],
                   edgecolors=SOURCE_EDGE, linewidths=0.6, alpha=0.9, zorder=3,
                   label=f'{cat} LCOE (n={len(g)})')
    n_zero = int((grp['lambda'] == 0).sum())
    ax.text(0.03, 0.97, f'λ = 0: {n_zero} of {len(grp)}', transform=ax.transAxes,
            va='top', fontsize=9, color=INK)
    ax.text(0.97, 0.03, 'rent > 0', transform=ax.transAxes, ha='right',
            fontsize=9, color=INK)
    ax.set_xscale('log')
    ax.set_yscale('log')
    ax.set_xlim(lo, hi)
    ax.set_ylim(lo, hi)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(usd_kwh_formatter))
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(usd_kwh_formatter))
    ax.set_xlabel('World Bank price P (USD/kWh, log)', fontsize=10)
    ax.set_title(TECH_SHORT[tech], fontsize=12)
    ax.legend(fontsize=8, loc='lower right', bbox_to_anchor=(1, 0.07),
              frameon=False)
    style_axes(ax)

axes[0].set_ylabel('Generation-weighted LCOE (USD/kWh, log)', fontsize=10)
fig.tight_layout()
save_fig(fig, 'fig_a_price_vs_lcoe.png')

# =====================================================================
# FIGURE B: Lambda distributions by technology (box + jitter)
# =====================================================================

rng = np.random.default_rng(0)
fig, ax = plt.subplots(figsize=(8, 5))
for i, tech in enumerate(techs):
    vals = df.loc[df['Group Technology'] == tech, 'lambda']
    ax.boxplot(vals, positions=[i], widths=0.4, patch_artist=True,
               boxprops=dict(facecolor=TECH_COLORS[tech], alpha=0.4),
               medianprops=dict(color='black', linewidth=1.5),
               flierprops=dict(marker='', linewidth=0))
    ax.scatter(rng.normal(0, 0.06, size=len(vals)) + i, vals, alpha=0.5, s=18,
               color=TECH_COLORS[tech], edgecolors='none', zorder=3)

ax.set_xticks(range(len(techs)))
ax.set_xticklabels(
    [f"{TECH_SHORT[t]}\nn={(df['Group Technology'] == t).sum()}, "
     f"λ=0: {((df['Group Technology'] == t) & (df['lambda'] == 0)).sum()}"
     for t in techs], fontsize=11)
ax.set_ylabel('Lambda (λ) = (P − LCOE) / P', fontsize=11)
ax.set_title(f'Lambda Distribution by Technology — LCOE Method ({TARGET_YEAR})',
             fontsize=13)
ax.set_ylim(-0.03, 1.03)
style_axes(ax, 'y')
save_fig(fig, 'fig_b_lambda_distributions.png')

# =====================================================================
# FIGURE C: Unfloored lambda — what the floor at 0 removes
# =====================================================================

CLIP_LOW = -2.0
fig, axes = plt.subplots(1, len(techs), figsize=(5 * len(techs), 4.5),
                         sharey=False, squeeze=False)
axes = axes[0]
fig.suptitle(f'Unfloored Lambda (P − LCOE) / P before the floor at 0 '
             f'({TARGET_YEAR})', fontsize=13, y=1.03)
bins = np.linspace(CLIP_LOW, 1, 31)

for ax, tech in zip(axes, techs):
    raw = df.loc[df['Group Technology'] == tech, 'lambda_raw']
    n_below = int((raw < CLIP_LOW).sum())
    shown = raw.clip(lower=CLIP_LOW)
    ax.hist(shown[shown < 0], bins=bins, color=NEUTRAL, edgecolor='white',
            label=f'set to 0 (n={int((raw <= 0).sum())})')
    ax.hist(shown[shown >= 0], bins=bins, color=TECH_COLORS[tech],
            edgecolor='white', alpha=0.85,
            label=f'kept (n={int((raw > 0).sum())})')
    ax.axvline(0, color=INK, lw=1.2, ls='--')
    ax.text(0.02, 0.97, 'LCOE > P', transform=ax.transAxes, va='top',
            fontsize=9, color=INK)
    if n_below:
        ax.text(0.02, 0.89, f'{n_below} below {CLIP_LOW:g} shown at {CLIP_LOW:g}',
                transform=ax.transAxes, va='top', fontsize=8, color=INK)
    ax.set_title(TECH_SHORT[tech], fontsize=12)
    ax.set_xlabel('(P − LCOE) / P', fontsize=10)
    ax.legend(fontsize=8.5, loc='upper center', frameon=False)
    style_axes(ax, 'y')

axes[0].set_ylabel('Number of countries', fontsize=11)
fig.tight_layout()
save_fig(fig, 'fig_c_unfloored_lambda.png')

# =====================================================================
# FIGURE D: Top-20 countries P×Q vs GEP
# =====================================================================

fig, axes = plt.subplots(1, len(techs), figsize=(6 * len(techs), 7), squeeze=False)
axes = axes[0]
fig.suptitle(f'Top 20 Countries: P×Q (grey) vs GEP after λ (color) — {TARGET_YEAR}',
             fontsize=14, y=1.02)

for ax, tech in zip(axes, techs):
    grp = (df[df['Group Technology'] == tech]
           .nlargest(20, 'pq').sort_values('pq', ascending=True))
    y_pos = np.arange(len(grp))
    ax.barh(y_pos, grp['pq'] / 1e6, color='lightgrey', edgecolor='none',
            label='P × Q')
    ax.barh(y_pos, grp['gep'] / 1e6, color=TECH_COLORS[tech], alpha=0.85,
            edgecolor='none', label='GEP (P×Q×λ)')
    x_pad = grp['pq'].max() / 1e6 * 0.01
    for y, (_, row) in zip(y_pos, grp.iterrows()):
        ax.text(row['pq'] / 1e6 + x_pad, y, f'λ={row["lambda"]:.2f}',
                va='center', fontsize=7, color='#333333')
    ax.set_yticks(y_pos)
    ax.set_yticklabels(grp['Country'].str[:25], fontsize=8)
    ax.set_xlabel('Value (millions USD)', fontsize=10)
    ax.set_xlim(right=grp['pq'].max() / 1e6 * 1.15)
    ax.set_title(TECH_SHORT[tech], fontsize=12)
    ax.legend(loc='lower right', fontsize=8)
    style_axes(ax, 'x')

fig.tight_layout()
save_fig(fig, 'fig_d_pq_vs_gep_top20.png')

# =====================================================================
# FIGURE E: Lambda vs share of global production
# =====================================================================

fig, axes = plt.subplots(1, len(techs), figsize=(5 * len(techs), 5),
                         sharey=True, squeeze=False)
axes = axes[0]
fig.suptitle(f'Lambda vs Share of Global Production ({TARGET_YEAR})',
             fontsize=14, y=1.02)

for ax, tech in zip(axes, techs):
    grp = df[df['Group Technology'] == tech].copy()
    grp['q_share'] = grp['Q'] / grp['Q'].sum() * 100
    ax.scatter(grp['q_share'], grp['lambda'],
               s=grp['Q'] / grp['Q'].max() * 200 + 10,
               alpha=0.6, color=TECH_COLORS[tech], edgecolors='none')
    for _, row in grp.nlargest(5, 'Q').iterrows():
        name = row['Country'] if len(row['Country']) <= 15 else row['ISO3 code']
        ax.annotate(name, (row['q_share'], row['lambda']), fontsize=7,
                    alpha=0.8, xytext=(5, 3), textcoords='offset points')
    ax.set_xlabel('Share of Global Production (%)', fontsize=10)
    ax.set_title(TECH_SHORT[tech], fontsize=12)
    ax.set_xlim(left=-1)
    style_axes(ax)

axes[0].set_ylabel('Lambda (λ)', fontsize=11)
fig.tight_layout()
save_fig(fig, 'fig_e_lambda_vs_production_share.png')

# =====================================================================
# FIGURE F: LCOE source — share of countries and of generation
# =====================================================================

rows = []
for tech in techs:
    grp = df[df['Group Technology'] == tech]
    for basis, weights in (('countries', None), ('generation', 'Q')):
        if weights is None:
            share = grp['lcoe_category'].value_counts(normalize=True)
        else:
            share = grp.groupby('lcoe_category')['Q'].sum() / grp['Q'].sum()
        rows.append({'label': f'{TECH_SHORT[tech]}\n% of {basis}',
                     **{c: share.get(c, 0) for c in SOURCE_ORDER}})
src = pd.DataFrame(rows).set_index('label').iloc[::-1]   # first tech on top

fig, ax = plt.subplots(figsize=(9, 0.62 * len(src) + 1.6))
left = np.zeros(len(src))
GAP = 0.004   # thin surface gap between stacked segments
for cat in SOURCE_ORDER:
    widths = src[cat].values
    ax.barh(src.index, np.maximum(widths - GAP, 0), left=left, height=0.62,
            color=SOURCE_COLORS[cat], label=cat)
    for y, (l, w) in enumerate(zip(left, widths)):
        if w >= 0.06:
            ax.text(l + w / 2, y, f'{w:.0%}', ha='center', va='center',
                    fontsize=8.5, color=SOURCE_TEXT[cat], fontweight='bold')
    left += widths

ax.set_xlim(0, 1)
ax.xaxis.set_major_formatter(mticker.PercentFormatter(1.0))
ax.set_title(f'Where Each Country\'s LCOE Comes From ({TARGET_YEAR}, '
             f'countries with a price)', fontsize=12)
ax.legend(ncol=3, loc='upper center', bbox_to_anchor=(0.5, -0.08),
          frameon=False, fontsize=9)
ax.tick_params(axis='y', labelsize=9)
style_axes(ax, 'x')
fig.tight_layout()
save_fig(fig, 'fig_f_lcoe_source_breakdown.png')

# =====================================================================
# FIGURE G: GEP outcome per country, from the 02 provision CSVs
# =====================================================================

OUTCOMES = [
    ('GEP > 0', '#2a78d6'),
    ('GEP = 0 (LCOE ≥ P)', '#eb6834'),
    ('NA: produces, no price', '#1baf7a'),
    ('NA: no production', NEUTRAL),
]
available = {
    tech: os.path.join(provision_dir,
                       f"{tech.replace(' ', '_').replace('/', '_')}_provision_gep.csv")
    for tech in techs
}
available = {t: p for t, p in available.items() if os.path.exists(p)}

if not available:
    print("\nNote: no 02 provision CSVs found in ../output — skipping fig_g.")
else:
    counts = {}
    for tech, path in available.items():
        prov = pd.read_csv(path)
        prov_col = [c for c in prov.columns if c.endswith('_provision')][0]
        counts[TECH_SHORT[tech]] = [
            int((prov[prov_col] > 0).sum()),
            int((prov[prov_col] == 0).sum()),
            int((prov['Q'].notna() & prov[prov_col].isna()).sum()),
            int(prov['Q'].isna().sum()),
        ]
        n_rows = len(prov)
    cnt = pd.DataFrame(counts, index=[o[0] for o in OUTCOMES]).T.iloc[::-1]

    fig, ax = plt.subplots(figsize=(10, 3.4))
    left = np.zeros(len(cnt))
    for name, color in OUTCOMES:
        widths = cnt[name].values
        ax.barh(cnt.index, np.maximum(widths - 1, 0), left=left, height=0.6,
                color=color, label=name)
        for y, (l, w) in enumerate(zip(left, widths)):
            if w >= 8:
                ax.text(l + w / 2, y, str(w), ha='center', va='center',
                        fontsize=9, color='white' if color != NEUTRAL else '#0b0b0b')
        left += widths
    ax.set_xlim(0, n_rows)
    ax.set_xlabel(f'Countries in the correspondence table (n={n_rows})', fontsize=10)
    ax.set_title(f'GEP Outcome per Country — LCOE Method ({TARGET_YEAR})',
                 fontsize=12)
    ax.legend(ncol=4, loc='upper center', bbox_to_anchor=(0.5, -0.28),
              frameon=False, fontsize=9)
    ax.tick_params(axis='y', labelsize=11)
    style_axes(ax, 'x')
    fig.tight_layout()
    save_fig(fig, 'fig_g_gep_outcomes.png')

# =====================================================================
# FIGURE H: Zero-rent countries — revenue valued at 0
# =====================================================================

TOP_N = 15
zero_techs = [t for t in techs
              if ((df['Group Technology'] == t) & (df['lambda'] == 0)).any()]
if not zero_techs:
    print("\nNo zero-rent countries — skipping fig_h.")
else:
    fig, axes = plt.subplots(1, len(zero_techs),
                             figsize=(6.5 * len(zero_techs), 6.5), squeeze=False)
    axes = axes[0]
    fig.suptitle(f'Zero-Rent Countries (LCOE ≥ P): Revenue Valued at 0 — '
                 f'{TARGET_YEAR}', fontsize=13, y=1.02)
    for ax, tech in zip(axes, zero_techs):
        grp = df[(df['Group Technology'] == tech) & (df['lambda'] == 0)]
        total_pq = grp['pq'].sum()
        share_q = grp['Q'].sum() / df.loc[df['Group Technology'] == tech, 'Q'].sum()
        top = grp.nlargest(TOP_N, 'pq').sort_values('pq')
        y_pos = np.arange(len(top))
        ax.barh(y_pos, top['pq'] / 1e6, color=TECH_COLORS[tech], alpha=0.85,
                height=0.7)
        x_pad = top['pq'].max() / 1e6 * 0.015
        for y, (_, row) in zip(y_pos, top.iterrows()):
            ax.text(row['pq'] / 1e6 + x_pad, y,
                    f"P {row['P_kwh'] * 100:.1f}¢ · LCOE {row['LCOE_kwh'] * 100:.1f}¢",
                    va='center', fontsize=7.5, color=INK)
        ax.set_yticks(y_pos)
        ax.set_yticklabels(top['Country'].str.replace(r' \(the\)$', '', regex=True)
                           .str.replace('United Kingdom of Great Britain and '
                                        'Northern Ireland', 'United Kingdom')
                           .str[:28], fontsize=8.5)
        ax.set_xlim(right=top['pq'].max() / 1e6 * 1.55)
        ax.set_xlabel('P × Q (millions USD)', fontsize=10)
        shown = f'top {TOP_N} of {len(grp)}' if len(grp) > TOP_N else f'all {len(grp)}'
        ax.set_title(f'{TECH_SHORT[tech]} — {shown} countries\n'
                     f'${total_pq / 1e9:.2f}B P×Q, {share_q:.1%} of generation',
                     fontsize=11)
        style_axes(ax, 'x')
    fig.tight_layout()
    save_fig(fig, 'fig_h_zero_rent_countries.png')

# =====================================================================
# MAPS
# =====================================================================

data_dir = os.path.join('..', 'data')
maps_dir = os.path.join(provision_dir, 'maps')

MAP_CRS = 'EPSG:8857'            # Equal Earth: equal-area world projection
SIMPLIFY_TOLERANCE_M = 5_000     # simplify borders (metres) for faster drawing
SMALL_COUNTRY_KM2 = 10_000       # below this, also draw the country as a dot
DROP_LABELS = {'ATA'}            # Antarctica: no data, takes up a third of the map

# Map styles shared by every map, so GEP = 0 and NA never look alike.
# NA is the light grey base map (hatched); GEP = 0 is a quiet off-white
# with a thin grey outline so the countries that earn no rent read as
# "no value" without dominating the map or vanishing into the white ocean.
NA_FACE = '#e3e3e3'              # NA (no price, or no IRENA record): base map
NA_EDGE = '#a3a3a3'              # hatch lines on the NA base
ZERO_COLOR = '#faf7f0'           # GEP = 0 (LCOE >= P): off-white
ZERO_EDGE = '#b3b3b3'            # outline for GEP = 0 countries
NA_HATCH = '////'
BORDER_COLOR = 'white'
DOT_EDGE = '#4d4d4d'
DOT_SIZE = 16                    # small-country dot size (points^2)

N_CLASSES = 5                    # quantile classes for the choropleths
# Log-scaled circles: the circle RADIUS rises by the same step for each
# tenfold rise in GEP, from CIRCLE_MIN_R_PT at CIRCLE_LOG_FLOOR_USD
# (smaller values get the minimum) to CIRCLE_MAX_R_PT at the largest GEP
# of any resource. Scaling the radius (not the area) with log10(GEP)
# keeps orders of magnitude visibly different.
CIRCLE_MIN_R_PT = 1.0
CIRCLE_MAX_R_PT = 19.0
CIRCLE_LOG_FLOOR_USD = 1e4
# Legends sit outside the map frame, to the right, so they never cover
# Pacific island dots or land
LEGEND_OUTSIDE = dict(loc='upper left', bbox_to_anchor=(1.0, 0.98))

plt.rcParams['hatch.linewidth'] = 0.5


def load_world():
    """Country polygons from the correspondence file, in Equal Earth."""
    world = gpd.read_file(os.path.join(data_dir, 'ee_r264_correspondence.gpkg'))
    world = world[['iso3_r250_id', 'iso3_r250_label', 'iso3_r250_name', 'geometry']]
    world = world.dropna(subset=['iso3_r250_id'])
    world = world[~world['iso3_r250_label'].isin(DROP_LABELS)]
    # Some entries have no polygon (e.g. Kosovo); they cannot be drawn
    has_geom = world.geometry.notna() & ~world.geometry.is_empty
    no_geom = sorted(world.loc[~has_geom, 'iso3_r250_name'])
    if no_geom:
        print(f"  No polygon in correspondence file, not mapped: {', '.join(no_geom)}")
    world = world[has_geom]
    world = world.to_crs(MAP_CRS)
    return world.set_geometry(world.geometry.simplify(SIMPLIFY_TOLERANCE_M))


def country_points(world):
    """
    One point per country (inside its largest polygon) and its total area
    in km2 (valid because Equal Earth is an equal-area projection). Used for
    proportional circles, small-country dots and GEP per km2.
    """
    parts = world.explode(index_parts=False)
    parts['area_m2'] = parts.geometry.area
    total_km2 = parts.groupby('iso3_r250_id')['area_m2'].sum() / 1e6
    largest = (parts.sort_values('area_m2')
               .drop_duplicates(subset='iso3_r250_id', keep='last'))
    pts = largest.geometry.representative_point()
    out = pd.DataFrame({'iso3_r250_id': largest['iso3_r250_id'].values,
                        'x': pts.x.values, 'y': pts.y.values})
    out['area_km2'] = out['iso3_r250_id'].map(total_km2)
    return out


def load_provision(tech, pts):
    """
    Read 02's provision CSV for one resource and label each country:
      positive  GEP > 0
      zero      GEP = 0 (all inputs exist, LCOE >= P)
      na        GEP is NA: no price, or no IRENA record for the resource
                (IRENA never reports a zero, so a missing record is NA)
    """
    sanitized = tech.replace(' ', '_').replace('/', '_')
    path = os.path.join(provision_dir, f'{sanitized}_provision_gep.csv')
    if not os.path.exists(path):
        return None
    prov = pd.read_csv(path)
    prov = prov.rename(columns={f'{sanitized}_provision': 'gep'})
    prov['status'] = np.select([prov['gep'] > 0, prov['gep'] == 0],
                               ['positive', 'zero'], default='na')
    # Share of global GEP for this resource, in percent (NA countries are
    # left out of the total, as they have no GEP)
    prov['gep_share_pct'] = prov['gep'] / prov['gep'].sum() * 100
    # GEP per MWh = (USD / GWh generated) / 1000 = P x lambda in USD/MWh
    prov['gep_per_mwh'] = prov['gep'] / prov['Q'] / 1000
    # GEP per km2 of country area
    prov['area_km2'] = prov['iso3_r250_id'].map(
        pts.set_index('iso3_r250_id')['area_km2'])
    prov['gep_per_km2'] = prov['gep'] / prov['area_km2']
    return prov


def tech_ramp(hex_color, n):
    """Sequential ramp in one resource's hue: pale tint -> base -> dark shade."""
    base = np.array(mcolors.to_rgb(hex_color))
    cmap = mcolors.LinearSegmentedColormap.from_list(
        'ramp', [base + (1 - base) * 0.72, base, base * 0.42])
    return [mcolors.to_hex(cmap(i / (n - 1))) for i in range(n)]


def pale_tint(hex_color, amount=0.68):
    base = np.array(mcolors.to_rgb(hex_color))
    return mcolors.to_hex(base + (1 - base) * amount)


def nice_round(x):
    """Round to 2 significant figures for legend class breaks."""
    if x == 0 or not np.isfinite(x):
        return x
    return float(f'{x:.2g}')


def fmt_break(v):
    """Legend number: no decimals from 10 up, else 2 significant figures
    written out in full (never scientific notation)."""
    if v >= 10:
        return f'{v:,.0f}'
    return np.format_float_positional(v, precision=2, unique=False,
                                      fractional=False, trim='-')


def quantile_classes(vals, tech):
    """Quantile class breaks (rounded) and colors for positive values."""
    breaks = np.unique([nice_round(b) for b in
                        np.quantile(vals, np.linspace(0, 1, N_CLASSES + 1))])
    breaks[0], breaks[-1] = vals.min(), vals.max()     # cover every value
    colors = tech_ramp(TECH_COLORS[tech], len(breaks) - 1)

    def color_of(v):
        i = np.searchsorted(breaks, v, side='right') - 1
        return colors[int(np.clip(i, 0, len(colors) - 1))]
    return breaks, colors, color_of


def merge_world(world, prov):
    gdf = world.merge(prov, on='iso3_r250_id', how='left', suffixes=('', '_prov'))
    gdf['status'] = gdf['status'].fillna('na')
    return gdf


def draw_status_layers(ax, gdf, positive_colors):
    """
    Fill every country: NA light grey + hatched, GEP = 0 off-white, GEP > 0 with
    `positive_colors` (a Series aligned to gdf, or one color string).
    """
    na = gdf[gdf['status'] == 'na']
    if not na.empty:
        na.plot(ax=ax, facecolor=NA_FACE, edgecolor=NA_EDGE, hatch=NA_HATCH,
                linewidth=0.2, zorder=1)
    zero = gdf[gdf['status'] == 'zero']
    if not zero.empty:
        zero.plot(ax=ax, color=ZERO_COLOR, zorder=1)
    pos = gdf[gdf['status'] == 'positive']
    if not pos.empty:
        fill = (positive_colors if isinstance(positive_colors, str)
                else list(positive_colors.loc[pos.index]))
        pos.plot(ax=ax, color=fill, zorder=1)
    # Thin white borders on top of every fill
    gdf.plot(ax=ax, facecolor='none', edgecolor=BORDER_COLOR, linewidth=0.15,
             zorder=2)
    # Grey outline on GEP = 0 countries, so off-white stays distinct from
    # the white ocean and white borders
    if not zero.empty:
        zero.plot(ax=ax, facecolor='none', edgecolor=ZERO_EDGE, linewidth=0.3,
                  zorder=3)


def draw_small_country_dots(ax, pts, prov, statuses, color_of=None,
                            value_col=None):
    """
    Dots for small countries that have a GEP value, styled like their
    polygons, so island states stay visible. NA countries get no dot.
    """
    small = pts[pts['area_km2'] < SMALL_COUNTRY_KM2].merge(
        prov[['iso3_r250_id', 'status'] + ([value_col] if value_col else [])],
        on='iso3_r250_id')
    small = small[small['status'].isin(statuses)]
    for status, grp in small.groupby('status'):
        if status == 'positive':
            face = list(grp[value_col].map(color_of))
        else:
            face = ZERO_COLOR
        ax.scatter(grp['x'], grp['y'], s=DOT_SIZE, c=face,
                   edgecolors=DOT_EDGE, linewidths=0.4, zorder=4)


def frame_map(ax, bounds, title):
    pad_x = (bounds[2] - bounds[0]) * 0.01
    ax.set_xlim(bounds[0] - pad_x, bounds[2] + pad_x)
    ax.set_ylim(bounds[1] - pad_x, bounds[3] + pad_x)
    ax.set_aspect('equal')
    ax.set_axis_off()
    ax.set_title(title, fontsize=12, loc='left')


def status_handles(prov):
    """Legend entries for GEP = 0 and NA, with country counts."""
    n = prov['status'].value_counts()
    return [
        Patch(facecolor=ZERO_COLOR, edgecolor=ZERO_EDGE, linewidth=0.6,
              label=f"GEP = 0, LCOE ≥ P ({n.get('zero', 0)})"),
        Patch(facecolor=NA_FACE, edgecolor=NA_EDGE, hatch=NA_HATCH,
              label=f"NA: no price or no IRENA record ({n.get('na', 0)})"),
    ]


def choropleth_map(world, pts, provs, value_col, legend_title, title, note,
                   filename):
    """Classed choropleth of a GEP rate, one panel per resource."""
    fig, axes = plt.subplots(len(provs), 1, figsize=(13.5, 5.4 * len(provs)),
                             squeeze=False)
    bounds = world.total_bounds
    for ax, (tech, prov) in zip(axes[:, 0], provs.items()):
        vals = prov.loc[prov['status'] == 'positive', value_col].dropna()
        breaks, colors, color_of = quantile_classes(vals, tech)
        gdf = merge_world(world, prov)
        pos_colors = gdf[value_col].map(
            lambda v: color_of(v) if pd.notna(v) and v > 0 else ZERO_COLOR)
        draw_status_layers(ax, gdf, pos_colors)
        draw_small_country_dots(ax, pts, prov, ['positive', 'zero'],
                                color_of=color_of, value_col=value_col)
        # Lowest class reads "< x" so tiny minimum values don't clutter it
        labels = [f'< {fmt_break(breaks[1])}'] + [
            f'{fmt_break(breaks[i])} – {fmt_break(breaks[i + 1])}'
            for i in range(1, len(colors))]
        class_handles = [Patch(facecolor=c, edgecolor='none', label=lab)
                         for c, lab in zip(colors, labels)]
        ax.legend(handles=class_handles[::-1] + status_handles(prov),
                  title=legend_title, fontsize=8.5, title_fontsize=9,
                  alignment='left', frameon=False, **LEGEND_OUTSIDE)
        frame_map(ax, bounds, title.format(tech=TECH_SHORT[tech], year=TARGET_YEAR))
    fig.text(0.01, 0.005, note + ' Classes are quintiles of countries with '
             'GEP > 0. Equal Earth projection. Dots mark countries under '
             f'{SMALL_COUNTRY_KM2:,} km².', fontsize=8, color=INK)
    fig.tight_layout()
    save_map(fig, filename)


def map_gep_share(world, pts, provs):
    """Map A: each country's GEP as a percentage of global GEP."""
    choropleth_map(world, pts, provs, 'gep_share_pct', '% of global GEP',
                   '{tech}: share of global GEP, {year}',
                   'Country GEP as a percentage of the global total for the '
                   'resource.', 'map_a_gep_share_of_global.png')


def map_gep_per_mwh(world, pts, provs):
    """Map D: GEP per MWh generated (= P x lambda)."""
    choropleth_map(world, pts, provs, 'gep_per_mwh', 'USD per MWh',
                   '{tech}: GEP per MWh generated (P × λ), {year}',
                   'GEP divided by generation.', 'map_d_gep_per_mwh.png')


def map_gep_per_km2(world, pts, provs):
    """Map C: GEP normalized by country area (USD per km2)."""
    choropleth_map(world, pts, provs, 'gep_per_km2', 'USD per km²',
                   '{tech}: GEP per km² of country area, {year}',
                   'GEP divided by country area.', 'map_c_gep_per_km2.png')


def map_gep_circles(world, pts, provs):
    """Map B: total GEP as proportional circles (shared size scale)."""
    fig, axes = plt.subplots(len(provs), 1, figsize=(13.5, 5.4 * len(provs)),
                             squeeze=False)
    bounds = world.total_bounds
    gep_max = max(p.loc[p['status'] == 'positive', 'gep'].max()
                  for p in provs.values())

    lo, hi = np.log10(CIRCLE_LOG_FLOOR_USD), np.log10(gep_max)

    def size(v):
        # circle RADIUS rises linearly with log10(GEP); scatter wants area
        frac = (np.log10(np.maximum(v, CIRCLE_LOG_FLOOR_USD)) - lo) / (hi - lo)
        radius = CIRCLE_MIN_R_PT + (CIRCLE_MAX_R_PT - CIRCLE_MIN_R_PT) * frac
        return radius ** 2

    # Reference circles for the legend: every second power of ten in range
    refs = [10.0 ** k for k in range(int(np.floor(hi)), int(np.ceil(lo)), -2)][::-1]

    def money(v):
        for div, unit in ((1e9, 'B'), (1e6, 'M'), (1e3, 'K')):
            if v >= div:
                return f'${v / div:,.0f}{unit}'
        return f'${v:,.0f}'

    for ax, (tech, prov) in zip(axes[:, 0], provs.items()):
        gdf = merge_world(world, prov)
        # Countries with GEP > 0 get a pale tint of the resource color under
        # their circle, so they read apart from GEP = 0 (off-white)
        draw_status_layers(ax, gdf, pale_tint(TECH_COLORS[tech]))
        draw_small_country_dots(ax, pts, prov, ['zero'])

        circ = (pts.merge(prov[prov['status'] == 'positive'][['iso3_r250_id', 'gep']],
                          on='iso3_r250_id')
                .sort_values('gep', ascending=False))    # small circles on top
        ax.scatter(circ['x'], circ['y'], s=size(circ['gep']),
                   color=TECH_COLORS[tech], alpha=0.75, edgecolors='white',
                   linewidths=0.5, zorder=5)

        size_handles = [
            Line2D([], [], marker='o', linestyle='none',
                   markersize=np.sqrt(size(r)), markerfacecolor=TECH_COLORS[tech],
                   markeredgecolor='white', alpha=0.8, label=money(r))
            for r in refs[::-1]]
        leg = ax.legend(handles=size_handles, title='Total GEP (2019 USD, log scale)',
                        fontsize=8.5, title_fontsize=9, alignment='left',
                        frameon=False, labelspacing=1.8, borderpad=1.0,
                        handletextpad=1.6, **LEGEND_OUTSIDE)
        ax.add_artist(leg)
        tint = Patch(facecolor=pale_tint(TECH_COLORS[tech]), edgecolor='none',
                     label=f"GEP > 0 ({int((prov['status'] == 'positive').sum())})")
        ax.legend(handles=[tint] + status_handles(prov), loc='upper left',
                  bbox_to_anchor=(1.0, 0.36), fontsize=8.5, frameon=False)
        total = prov.loc[prov['status'] == 'positive', 'gep'].sum()
        frame_map(ax, bounds, f'{TECH_SHORT[tech]}: total GEP '
                              f'${total / 1e9:,.1f}B, {TARGET_YEAR}')
    fig.text(0.01, 0.005, 'Circle radius grows by the same amount for each '
             f'tenfold increase in GEP (log scale; values under '
             f'{money(CIRCLE_LOG_FLOOR_USD)} get the smallest circle), on the '
             'same scale in every panel. Equal Earth projection.',
             fontsize=8, color=INK)
    fig.tight_layout()
    save_map(fig, 'map_b_gep_circles.png')


def save_map(fig, name):
    path = os.path.join(maps_dir, name)
    fig.savefig(path, dpi=200, bbox_inches='tight', facecolor='white')
    plt.close(fig)
    print(f"Saved: {path}")


def make_maps():
    sanitized = [t.replace(' ', '_') for t in techs]
    if not any(os.path.exists(os.path.join(provision_dir, f'{s}_provision_gep.csv'))
               for s in sanitized):
        print("\nNote: no 02 provision CSVs found in ../output — skipping maps.")
        return
    os.makedirs(maps_dir, exist_ok=True)
    print("\nDrawing maps ...")
    world = load_world()
    pts = country_points(world)
    provs = {t: load_provision(t, pts) for t in techs}
    provs = {t: p for t, p in provs.items() if p is not None}
    map_gep_share(world, pts, provs)
    map_gep_circles(world, pts, provs)
    map_gep_per_km2(world, pts, provs)
    map_gep_per_mwh(world, pts, provs)

make_maps()

print("\n" + "=" * 70)
print("DIAGNOSTICS COMPLETE")
print(f"Figures saved to: {output_dir}")
print(f"Maps saved to:    {maps_dir}")
print("=" * 70)